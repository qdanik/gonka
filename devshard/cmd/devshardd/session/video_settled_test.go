package session

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	devshardpkg "devshard"
	"devshard/bridge"
	"devshard/cmd/devshardd/video"
	"devshard/host"
	"devshard/internal/testutil"
	"devshard/transport"
	"devshard/types"
)

const leftPrompt = `{"model":"wan","prompt":"a cat","width":64,"height":64,"seconds":1,"fps":8,"seed":7,"max_tokens":1000}`

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(request *http.Request) (*http.Response, error) { return f(request) }

type countedEngine struct {
	devshardpkg.InferenceEngine
	runs atomic.Int32
}

func (e *countedEngine) Execute(ctx context.Context, request devshardpkg.ExecuteRequest) (*devshardpkg.ExecuteResult, error) {
	e.runs.Add(1)
	return e.InferenceEngine.Execute(ctx, request)
}

// peerlessBridge knows no peer's URL, so a session makes no peer client: one would dial the network and retry for as long as it is not closed.
type peerlessBridge struct{ bridge.MainnetBridge }

func (peerlessBridge) GetHostInfo(address string) (*bridge.HostInfo, error) {
	return &bridge.HostInfo{Address: address}, nil
}

// newLeftVideoHost is a restarted host with one unfinished video of openedEscrow on its disk. Its ML node has the video unless isLost; asked counts the node's requests. Call it inside a synctest bubble: the host's goroutines and SQLite pool must not cross it.
func newLeftVideoHost(t *testing.T, isLost bool) (opened *openedHost, asked *atomic.Int32) {
	t.Helper()
	opened, asked = &openedHost{}, &atomic.Int32{}
	opened.manager, _, opened.user, opened.members = setupBindTestGroupSignedBy(t, openedEscrow, openedExecutor)
	opened.manager.bridge = peerlessBridge{opened.manager.bridge}
	opened.applyDiffs(t, 1, []byte(`{}`))
	// No peer lookup of that session may still run when a test changes the manager, or when cleanup closes the store.
	synctest.Wait()
	t.Cleanup(synctest.Wait)
	// A failed assertion must not leave a session's workers in the bubble: that panic ends the whole package's run.
	t.Cleanup(opened.manager.CloseHosts)
	directory := t.TempDir()
	opened.videos = directory
	job, err := json.Marshal(map[string]any{"endpoint": "http://ml-node", "video_id": "c0de", "prompt": []byte(leftPrompt), "state": video.State{Status: video.StatusInProgress}})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(directory, openedEscrow+"-"+strconv.Itoa(openedInference)+".json"), job, 0o600))
	library, err := video.NewLibrary(directory)
	require.NoError(t, err)
	node := roundTrip(func(request *http.Request) (*http.Response, error) {
		asked.Add(1)
		status, body := http.StatusOK, `{"id":"c0de","status":"completed","request":`+openedRequest+`,"commitment":{"id":"c0de","root":"beef"}}`
		if isLost {
			status, body = http.StatusNotFound, `{}`
		} else if strings.HasSuffix(request.URL.Path, "/content") {
			body = "mp4"
		}
		return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	opened.manager.SetVideos(library)
	opened.manager.SetVideoSteps(video.NewRunner(library, &http.Client{Transport: node}))
	return opened, asked
}

// videoStatus asks the status route for the video as the escrow's creator.
func (o *openedHost) videoStatus(t *testing.T) video.Status {
	t.Helper()
	server := echo.New()
	o.manager.Register(server.Group(""))
	now := time.Now().Unix()
	signature, err := transport.SignRequest(o.user, openedEscrow, video.SignedTarget(http.MethodGet, openedInference, ""), now)
	require.NoError(t, err)
	request := httptest.NewRequest(http.MethodGet, "/sessions/"+openedEscrow+"/videos/"+strconv.Itoa(openedInference), nil)
	request.Header.Set(transport.HeaderSignature, hex.EncodeToString(signature))
	request.Header.Set(transport.HeaderTimestamp, strconv.FormatInt(now, 10))
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
	var state video.State
	require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &state))
	return state.Status
}

// Test flow:
//  1. Restart a host with an unfinished video of a settled escrow, whose ML node has the video or has lost it.
//  2. Recover the sessions and assert the video's status is completed, or failed when it was lost.
func TestARestartedHostFinishesASettledEscrowsVideo(t *testing.T) {
	for name, want := range map[string]video.Status{"the node has it": video.StatusCompleted, "the node lost it": video.StatusFailed} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				opened, _ := newLeftVideoHost(t, want == video.StatusFailed)
				require.NoError(t, opened.manager.store.MarkSettled(openedEscrow))

				require.NoError(t, opened.manager.RecoverSessionsContext(context.Background()))
				synctest.Wait()

				require.Equal(t, want, opened.videoStatus(t))
			})
		})
	}
}

// Test flow:
//  1. Restart a host with an unfinished video of an active escrow, and recover the sessions.
//  2. Assert the session runs it once and nothing else asks the ML node.
//  3. Settle the escrow, look for settled videos, and assert it is still not run again.
func TestAnActiveEscrowsVideoRunsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opened, asked := newLeftVideoHost(t, false)
		engine := &countedEngine{InferenceEngine: opened.manager.engine}
		opened.manager.engine = engine

		require.NoError(t, opened.manager.RecoverSessionsContext(context.Background()))
		synctest.Wait()
		require.EqualValues(t, 1, engine.runs.Load())

		require.NoError(t, opened.manager.HandleSettlementFinalized(openedEscrow))
		opened.manager.finishSettledVideos()
		synctest.Wait()
		require.EqualValues(t, 1, engine.runs.Load())
		require.Zero(t, asked.Load())
		opened.manager.WaitRecoveryRepairs()
	})
}

// Test flow:
//  1. Restart a host with an unfinished video of an active escrow, and stop the recovery before it loads the escrow.
//  2. Assert the ML node is not asked: the video waits for the escrow's session.
func TestAnActiveEscrowsVideoWaitsForItsSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opened, asked := newLeftVideoHost(t, false)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		require.NoError(t, opened.manager.RecoverSessionsContext(ctx))
		synctest.Wait()

		require.Zero(t, asked.Load())
	})
}

// Test flow:
//  1. Restart a host whose stored diffs finalized the escrow, so the record is drained while the row is still active.
//  2. Recover the sessions and assert the video is completed, though no session takes it.
//  3. See the settlement after the scan, look again, and assert the video is completed and the ML node is not asked again.
func TestAVideoOfAFinalizedEscrowIsFinished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opened, asked := newLeftVideoHost(t, false)
		finalizeEscrow(t, opened)

		require.NoError(t, opened.manager.RecoverSessionsContext(context.Background()))
		synctest.Wait()
		require.Equal(t, video.StatusCompleted, opened.videoStatus(t))
		seen := asked.Load()

		require.NoError(t, opened.manager.HandleSettlementFinalized(openedEscrow))
		opened.manager.finishSettledVideos()
		synctest.Wait()

		require.Equal(t, video.StatusCompleted, opened.videoStatus(t))
		require.Equal(t, seen, asked.Load())
		opened.manager.WaitRecoveryRepairs()
	})
}

// finalizeEscrow stores the diffs that take the escrow to its settlement phase, which drains the live records.
func finalizeEscrow(t *testing.T, opened *openedHost) {
	t.Helper()
	session, _, err := opened.manager.recoverStoredSession(openedEscrow)
	require.NoError(t, err)
	finalize := &types.DevshardTx{Tx: &types.DevshardTx_FinalizeRound{FinalizeRound: &types.MsgFinalizeRound{}}}
	diffs := []types.Diff{testutil.SignDiff(t, opened.user, openedEscrow, 2, []*types.DevshardTx{finalize})}
	for nonce := uint64(3); nonce <= uint64(2+len(opened.members)); nonce++ {
		diffs = append(diffs, testutil.SignDiff(t, opened.user, openedEscrow, nonce, nil))
	}
	_, err = session.Host().HandleRequest(t.Context(), host.HostRequest{Diffs: diffs})
	require.NoError(t, err)
	require.Equal(t, types.PhaseSettlement, session.Host().SnapshotState().Phase)
}

// Test flow:
//  1. Ask the host of an active escrow to resume a video of an inference it has no record of, and assert it keeps the video for itself: a later diff can bring the record.
//  2. Finalize the escrow, ask again, and assert it leaves the video to the caller.
func TestOnlyAFinalizedEscrowLeavesAVideoWithoutARecordToTheCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opened, _ := newLeftVideoHost(t, false)
		session, _, err := opened.manager.recoverStoredSession(openedEscrow)
		require.NoError(t, err)
		require.True(t, session.Host().ResumeVideo(t.Context(), openedInference+1, []byte(leftPrompt)))

		finalizeEscrow(t, opened)
		session, _, err = opened.manager.recoverStoredSession(openedEscrow)
		require.NoError(t, err)

		require.False(t, session.Host().ResumeVideo(t.Context(), openedInference+1, []byte(leftPrompt)))
	})
}

// Test flow:
//  1. Restart a host of a finalized escrow whose ML node does not answer yet.
//  2. Load the escrow's session twice, as a release and a reload do, and assert the node is asked by one run only.
func TestAReloadedSessionDoesNotRunAVideoAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opened, asked := newLeftVideoHost(t, false)
		finalizeEscrow(t, opened)
		session, _, err := opened.manager.recoverStoredSession(openedEscrow)
		require.NoError(t, err)

		answer := make(chan struct{})
		library, err := video.NewLibrary(opened.videos)
		require.NoError(t, err)
		opened.manager.SetVideoSteps(video.NewRunner(library, &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
			asked.Add(1)
			<-answer
			return &http.Response{StatusCode: http.StatusNotFound, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{}`))}, nil
		})}))

		opened.manager.resumeVideos(session.Host())
		synctest.Wait()
		opened.manager.resumeVideos(session.Host())
		synctest.Wait()

		// Release the node before asserting, so a failure leaves no request blocked in the bubble.
		runs := asked.Load()
		close(answer)
		synctest.Wait()
		require.EqualValues(t, 1, runs)
	})
}

type settledBridge struct{ bridge.MainnetBridge }

func (settledBridge) GetEscrow(escrowID string) (*bridge.EscrowInfo, error) {
	return &bridge.EscrowInfo{EscrowID: escrowID, Settled: true}, nil
}

// Test flow:
//  1. Restart a host with an unfinished video of an escrow that was settled while the host was down.
//  2. Recover the sessions, which learns of the settlement from the chain, and assert the video is completed.
func TestAVideoOfAnEscrowSettledWhileTheHostWasDownIsFinished(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opened, _ := newLeftVideoHost(t, false)
		opened.manager.bridge = settledBridge{opened.manager.bridge}

		require.NoError(t, opened.manager.RecoverSessionsContext(context.Background()))
		synctest.Wait()

		require.Equal(t, video.StatusCompleted, opened.videoStatus(t))
	})
}
