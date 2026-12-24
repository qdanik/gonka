package session

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"common/httpguard"
	devshardpkg "devshard"
	"devshard/cmd/devshardd/video"
	"devshard/host"
	"devshard/internal/testutil"
	"devshard/signing"
	"devshard/storage"
	"devshard/transport"
	"devshard/transport/rpcpb"
	"devshard/types"
)

const (
	openedEscrow    = "42"
	openedInference = 1
	openedExecutor  = 1
	openedModel     = "wan"
	openedPrompt    = `{"prompt":"a cat","width":64,"height":64,"seconds":1,"fps":8,"seed":7,"max_tokens":1000}`
	openedRequest   = `{"model":"wan","prompt":"a cat","size":"64x64","aspect_ratio":"1:1","seconds":"1","fps":8.0,"seed":7}`
)

// openedHost is a host with one video in its library, reached by the members of its group over their signed connection. asked is what its ML node was asked about a step, and job the file that keeps the video's record.
type openedHost struct {
	url     string
	manager *HostManager
	user    *signing.Secp256k1Signer
	members []*signing.Secp256k1Signer
	asked   []string
	job     string
}

// newOpenedHost starts the host of localSlot, whose ML node answers open and reveal with answerStep, and applies the first diffs of the inference.
func newOpenedHost(t *testing.T, localSlot, diffs int, isVideoKept bool, answerStep http.HandlerFunc) *openedHost {
	t.Helper()
	httpguard.SetAllowPrivate(true)
	t.Cleanup(func() { httpguard.SetAllowPrivate(false) })
	opened := &openedHost{}
	node := http.NewServeMux()
	node.HandleFunc("POST /v1/videos/committed", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"request":`+openedRequest+`,"commitment":{"id":"c0de","root":"beef"}}`)
	})
	node.HandleFunc("GET /v1/videos/committed/c0de/content", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "mp4")
	})
	node.HandleFunc("POST /v1/videos/committed/c0de/{step}", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		opened.asked = append(opened.asked, r.PathValue("step")+" "+string(body))
		answerStep(w, r)
	})
	nodeServer := httptest.NewServer(node)
	t.Cleanup(nodeServer.Close)

	manager, _, user, members := setupBindTestGroupSignedBy(t, openedEscrow, localSlot)
	opened.manager, opened.user, opened.members = manager, user, members
	directory := t.TempDir()
	opened.job = filepath.Join(directory, "42-1.json")
	library, err := video.NewLibrary(directory, 1, time.Hour)
	require.NoError(t, err)
	runner := video.NewRunner(library, nodeServer.Client())
	record := []byte(`{}`)
	if isVideoKept {
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		answer, err := runner.Generate(ctx, video.Task{EscrowID: openedEscrow, Nonce: openedInference, Model: openedModel, Body: []byte(openedPrompt)},
			func(_ context.Context, run func(string) (*http.Response, error)) (*http.Response, error) {
				return run(nodeServer.URL)
			})
		require.NoError(t, err)
		require.NotZero(t, answer.Tokens)
		record = answer.Response
	}
	manager.SetVideoSteps(runner)

	e := echo.New()
	manager.Register(e.Group(devshardpkg.VersionedRoutePrefix(testutil.RuntimeTestVersion)))
	server := httptest.NewServer(e)
	t.Cleanup(server.Close)
	opened.url = server.URL

	promptHash, responseHash := sha256.Sum256([]byte(openedPrompt)), sha256.Sum256(record)
	signed := testutil.FinishDiffs(t, user, members[openedExecutor], openedEscrow,
		&types.MsgStartInference{InferenceId: openedInference, PromptHash: promptHash[:], Model: openedModel, InputLength: 10, MaxTokens: 1000, StartedAt: 1000},
		&types.MsgFinishInference{ResponseHash: responseHash[:], ServedHash: responseHash[:], OutputTokens: 32, ExecutorSlot: openedExecutor})
	session, err := manager.create(openedEscrow, nil)
	require.NoError(t, err)
	_, err = session.Host().HandleRequest(t.Context(), host.HostRequest{Diffs: signed[:diffs]})
	require.NoError(t, err)
	return opened
}

// age makes the host take the video for one made so long ago.
func (o *openedHost) age(t *testing.T, age time.Duration) {
	t.Helper()
	job, err := os.ReadFile(o.job)
	require.NoError(t, err)
	madeAt := regexp.MustCompile(`"made_at":"[^"]+"`)
	require.Regexp(t, madeAt, string(job))
	job = madeAt.ReplaceAll(job, []byte(`"made_at":"`+time.Now().Add(-age).Format(time.RFC3339Nano)+`"`))
	require.NoError(t, os.WriteFile(o.job, job, 0o600))
}

func (o *openedHost) randomness(t *testing.T) []byte {
	t.Helper()
	value, err := host.DeriveCheckRandomness(o.manager.store, openedEscrow, openedInference, 3)
	require.NoError(t, err)
	return value
}

func (o *openedHost) open(t *testing.T, caller signing.Signer, request *rpcpb.OpenVideoRequest, write func([]byte) error) error {
	t.Helper()
	config := transport.DefaultClientConfig()
	config.RoutePrefix = devshardpkg.VersionedRoutePrefix(testutil.RuntimeTestVersion)
	client := transport.SelectTransport(transport.NewHTTPClient(o.url, openedEscrow, caller, config), o.manager.signer.Address(), transport.ParseRPCEndpoints(transport.EndpointPayload), nil)
	rpc, isRPC := client.(*transport.RPCClient)
	require.True(t, isRPC)
	defer rpc.Close()
	return rpc.OpenVideo(t.Context(), request, write)
}

func answerText(text string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, text) }
}

// Test flow:
//  1. Ask until when a video has to be opened that was confirmed at second 1001 and whose finish this host has just stored, and on inferences the host does not know.
//  2. Assert the deadline is the seal grace after the finish was stored, whenever the video was confirmed, and that an unknown one is an error and no time.
//  3. Assert a longer seal grace gives no more than the three hours an ML node keeps the steps.
func TestTheTimeToOpenAVideoCountsFromItsFinish(t *testing.T) {
	const liveOpenTime = time.Hour
	before := time.Now().Truncate(time.Second)
	manager := newOpenedHost(t, openedExecutor, 3, false, nil).manager
	_, err := manager.SessionServer(openedEscrow)
	require.NoError(t, err)

	end, err := manager.VideoOpenDeadline(openedEscrow, openedInference)
	require.NoError(t, err)
	require.WithinRange(t, end, before.Add(liveOpenTime), time.Now().Add(liveOpenTime))
	require.Equal(t, maxVideoOpenTime, videoOpenTime(types.SessionConfig{InferenceSealGraceSeconds: 100_000}))

	_, err = manager.VideoOpenDeadline(openedEscrow, openedInference+1)
	require.ErrorIs(t, err, types.ErrInferenceNotFound)
	_, err = manager.VideoOpenDeadline("another", openedInference)
	require.ErrorIs(t, err, storage.ErrSessionNotFound)
}

// Test flow:
//  1. Let another member open a finished video that is almost too old, then reveal the same step.
//  2. Assert it gets the ML node's messages, and that the node was asked with this host's random value and the member's hash.
func TestAMemberOpensAFinishedVideo(t *testing.T) {
	opened := newOpenedHost(t, openedExecutor, 3, true, answerText("message"))
	opened.age(t, maxVideoOpenTime-time.Minute)
	randomness, answerHash := opened.randomness(t), sha256.Sum256([]byte("answer"))

	for _, hash := range [][]byte{nil, answerHash[:]} {
		var got bytes.Buffer
		require.NoError(t, opened.open(t, opened.members[0], &rpcpb.OpenVideoRequest{InferenceId: openedInference, Randomness: randomness, AnswerHash: hash}, func(piece []byte) error {
			got.Write(piece)
			return nil
		}))
		require.Equal(t, "message", got.String())
	}

	value := hex.EncodeToString(randomness)
	require.Equal(t, []string{
		`open {"randomness":"` + value + `"}`,
		`reveal {"randomness":"` + value + `","answer":"` + hex.EncodeToString(answerHash[:]) + `"}`,
	}, opened.asked)
}

// Test flow:
//  1. Ask for a step as a non-member, of another host's video, of an unfinished one, of one the host keeps nothing about, of one that is too old, with another random value and with a malformed hash.
//  2. Assert each is refused with its own code and the ML node is never asked.
func TestAStepIsRefused(t *testing.T) {
	for name, refused := range map[string]struct {
		localSlot, diffs int
		isGone, isOwner  bool
		randomness, hash []byte
		age              time.Duration
		want             connect.Code
	}{
		"non-member":           {localSlot: 1, diffs: 3, isOwner: true, want: connect.CodePermissionDenied},
		"another host's":       {localSlot: 2, diffs: 3, want: connect.CodeNotFound},
		"unfinished":           {localSlot: 1, diffs: 2, randomness: []byte{1}, want: connect.CodeFailedPrecondition},
		"unknown":              {localSlot: 1, diffs: 0, randomness: []byte{1}, want: connect.CodeFailedPrecondition},
		"gone":                 {localSlot: 1, diffs: 3, isGone: true, want: connect.CodeOutOfRange},
		"too old":              {localSlot: 1, diffs: 3, age: maxVideoOpenTime + time.Second, want: connect.CodeOutOfRange},
		"another random value": {localSlot: 1, diffs: 3, randomness: make([]byte, sha256.Size), want: connect.CodePermissionDenied},
		"no random value":      {localSlot: 1, diffs: 3, randomness: []byte{}, want: connect.CodePermissionDenied},
		"malformed hash":       {localSlot: 1, diffs: 3, hash: []byte{1}, want: connect.CodeInvalidArgument},
	} {
		t.Run(name, func(t *testing.T) {
			opened := newOpenedHost(t, refused.localSlot, refused.diffs, !refused.isGone, answerText("message"))
			if refused.age > 0 {
				opened.age(t, refused.age)
			}
			caller := opened.members[0]
			if refused.isOwner {
				caller = opened.user
			}
			randomness := refused.randomness
			if randomness == nil {
				randomness = opened.randomness(t)
			}

			err := opened.open(t, caller, &rpcpb.OpenVideoRequest{InferenceId: openedInference, Randomness: randomness, AnswerHash: refused.hash}, func([]byte) error {
				t.Error("a refused call must return no data")
				return nil
			})

			require.Equal(t, refused.want, connect.CodeOf(err), "%v", err)
			require.Empty(t, opened.asked)
		})
	}
}

// Test flow:
//  1. Let the ML node answer an opening with an error, with another open round, and with a message it breaks off.
//  2. Assert the caller gets an error each time, also after it received a part.
func TestABrokenOpeningIsAnError(t *testing.T) {
	for name, broken := range map[string]struct {
		answer http.HandlerFunc
		want   connect.Code
	}{
		"lost by the node": {func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) }, connect.CodeNotFound},
		"another round":    {func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusConflict) }, connect.CodeInternal},
		"broken off": {func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "half of the mes")
			_ = http.NewResponseController(w).Flush()
			panic(http.ErrAbortHandler)
		}, connect.CodeInternal},
	} {
		t.Run(name, func(t *testing.T) {
			opened := newOpenedHost(t, openedExecutor, 3, true, broken.answer)
			err := opened.open(t, opened.members[0], &rpcpb.OpenVideoRequest{InferenceId: openedInference, Randomness: opened.randomness(t)}, func([]byte) error { return nil })
			require.Equal(t, broken.want, connect.CodeOf(err), "%v", err)
		})
	}
}

// Test flow:
//  1. Open a video whose message is far larger than what either host may hold.
//  2. Assert it arrives whole and the heap never grows by more than a small part of it.
func TestALargeOpeningIsNotCollected(t *testing.T) {
	const size, maxGrowth = 128 << 20, 32 << 20
	block := make([]byte, 1<<20)
	opened := newOpenedHost(t, openedExecutor, 3, true, func(w http.ResponseWriter, _ *http.Request) {
		for range size / len(block) {
			_, _ = w.Write(block)
		}
	})
	randomness := opened.randomness(t)
	liveHeap := func() uint64 {
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return stats.HeapAlloc
	}
	before, received, highest := liveHeap(), 0, uint64(0)

	err := opened.open(t, opened.members[0], &rpcpb.OpenVideoRequest{InferenceId: openedInference, Randomness: randomness}, func(piece []byte) error {
		require.LessOrEqual(t, len(piece), 1<<20)
		if received/(16<<20) != (received+len(piece))/(16<<20) {
			highest = max(highest, liveHeap())
		}
		received += len(piece)
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, size, received)
	require.Less(t, highest, before+maxGrowth)
}
