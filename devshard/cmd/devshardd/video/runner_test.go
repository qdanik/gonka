package video

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"common/completionapi"
)

const (
	testEscrow    = "42"
	testRunBudget = 32 * time.Minute
	testEndpoint  = "http://ml-node"
	nextEndpoint  = "http://next-ml-node"
	movie         = "not really an mp4"
	madeCat       = `{"prompt":"a cat","model":"m","seconds":"5","size":"1280x720","fps":24.0,"aspect_ratio":"16:9","num_outputs_per_prompt":1,"seed":7}`
)

func lockTestNode(ctx context.Context, run func(string) (*http.Response, error)) (*http.Response, error) {
	for _, endpoint := range []string{testEndpoint, nextEndpoint} {
		answered, err := run(endpoint)
		if err == nil && answered.StatusCode < http.StatusInternalServerError {
			return answered, nil
		}
		if ctx.Err() != nil {
			break
		}
	}
	return nil, errors.New("no node took the video")
}

func newTestRunner(t *testing.T, scripted *mlNode, directory string, maxRunning int) (*Runner, *Library) {
	t.Helper()
	library, err := NewLibrary(directory, maxRunning, time.Hour)
	require.NoError(t, err)
	return NewRunner(library, &http.Client{Transport: scripted}), library
}

func catTask(nonce uint64) Task {
	return Task{EscrowID: testEscrow, Nonce: nonce, Model: "m", Body: []byte(catVideo)}
}

func resumedCatTask(nonce uint64) Task {
	task := catTask(nonce)
	task.IsStartedElsewhere = true
	return task
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return ctx
}

func decodeResponse(t *testing.T, answer Answer) response {
	t.Helper()
	var decoded response
	require.NoError(t, json.Unmarshal(answer.Response, &decoded))
	return decoded
}

func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var written bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&written, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return &written
}

func requireKeptFiles(t *testing.T, directory string, want ...string) {
	t.Helper()
	entries, err := os.ReadDir(directory)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	require.ElementsMatch(t, want, names)
}

// Test flow:
//  1. Generate a video on a node that commits to it.
//  2. Assert the node got only the allowed fields, the file is kept and the answer claims the video's tokens.
//  3. Assert the signed record carries the node's request, with 24.0 still 24.0, and its commitment.
//  4. Assert a second call answers from disk without the node, and the job on disk still names the node and the commitment.
func TestAVideoIsMadeOnceAndKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scripted := finishingNode()
		runner, library := newTestRunner(t, scripted, t.TempDir(), 1)

		answer, err := runner.Generate(testContext(t), catTask(7), lockTestNode)
		require.NoError(t, err)

		require.EqualValues(t, 108_000, answer.Tokens)
		made := decodeResponse(t, answer)
		require.Equal(t, StatusCompleted, made.Status)
		require.EqualValues(t, len(movie), made.Bytes)
		require.EqualValues(t, 108_000, made.Usage.CompletionTokens)
		require.Equal(t, map[string][]string{
			"model": {"m"}, "prompt": {"a cat"}, "size": {"1280x720"}, "aspect_ratio": {"16:9"}, "seconds": {"5"}, "fps": {"24"},
		}, scripted.form)
		require.Contains(t, string(answer.Response), `"fps":24.0,`)
		require.JSONEq(t, madeCat, string(made.Request))
		require.Equal(t, &Commitment{ID: "c0de", Root: "beef"}, made.Commitment)

		file, err := library.Open(testEscrow, 7)
		require.NoError(t, err)
		defer func() { _ = file.Close() }()
		kept, err := io.ReadAll(file)
		require.NoError(t, err)
		require.Equal(t, movie, string(kept))
		state, err := library.State(testEscrow, 7)
		require.NoError(t, err)
		require.Equal(t, State{Status: StatusCompleted, Progress: doneProgress, Bytes: made.Bytes, SHA256: made.SHA256}, state)

		served, err := completionapi.StripForGateway(answer.Response)
		require.NoError(t, err)
		require.Equal(t, string(served), string(answer.Response), "the stored bytes are the served ones")

		again, err := runner.Generate(testContext(t), catTask(7), lockTestNode)
		require.NoError(t, err)
		require.JSONEq(t, string(answer.Response), string(again.Response))
		require.Equal(t, answer.Tokens, again.Tokens)
		require.Equal(t, []string{testEndpoint}, scripted.creates())
		require.Equal(t, []string{"GET " + testEndpoint + "/v1/videos/committed/c0de/content"}, scripted.downloads)
		stored, err := library.load(videoKey{testEscrow, 7})
		require.NoError(t, err)
		require.Equal(t, testEndpoint, stored.Endpoint)
		require.Equal(t, *made.Commitment, stored.Committed.Commitment)
	})
}

// Test flow:
//  1. Generate videos the node refuses, fails, breaks off, never finishes, makes for another request or never hands over, and one the host itself refuses. The node's lock moves on after every error and every 5xx, as the engine's does.
//  2. Assert each still has an answer, at no cost, with the code of the side at fault, at the runner's limit at the latest.
//  3. Assert no node was asked a second time for the same video.
//  4. Assert the node's words about its own failure are in neither the answer nor the host's log, which has their status and length, and the prompt is not in the log.
//  5. Assert the owner reads the same reason from the host.
func TestAVideoThatCannotBeMadeCostsNothing(t *testing.T) {
	for name, testCase := range map[string]struct {
		body           string
		createStatus   int
		createBody     string
		createError    error
		createTime     time.Duration
		downloadStatus int
		breaksDownload bool
		wantCode       int
		wantMessage    string
		hiddenWords    string
		wantLogged     string
		wantDownloads  int
		wantTime       time.Duration
	}{
		"the host refuses the request":  {body: `{"prompt":"a cat"}`, wantCode: http.StatusBadRequest, wantMessage: "width"},
		"the node refuses the request":  {createStatus: 422, createBody: `{"detail":"size must be divisible by 16"}`, wantCode: http.StatusBadRequest, wantMessage: "divisible"},
		"the refusal quotes the prompt": {createStatus: 400, createBody: `{"detail":"bad prompt: a cat"}`, wantCode: http.StatusBadRequest, wantMessage: "bad prompt: a cat"},
		"a refusal without a reason":    {createStatus: 422, createBody: `{"detail":null}`, wantCode: http.StatusBadRequest, wantMessage: "answered 422"},
		"the node has no plugin":        {createStatus: 404, createBody: `{"detail":"Not Found"}`, wantCode: http.StatusBadGateway, wantMessage: "could not make", hiddenWords: "Not Found", wantLogged: "answered 404 with 9 bytes"},
		"the generation breaks down":    {createStatus: 500, createBody: `{"detail":"no file /models/h3"}`, wantCode: http.StatusBadGateway, wantMessage: "could not make", hiddenWords: "no file /models/h3", wantLogged: "answered 500 with 18 bytes"},
		"the failure quotes the prompt": {createStatus: 500, createBody: `{"detail":"cannot render: a cat"}`, wantCode: http.StatusBadGateway, wantMessage: "could not make", hiddenWords: "cannot render: a cat", wantLogged: "answered 500 with 20 bytes"},
		"the node's proxy gives up":     {createStatus: 502, createBody: "vLLM connection failed", createTime: 15 * time.Minute, wantCode: http.StatusBadGateway, wantMessage: "could not make", wantTime: 15 * time.Minute},
		"the connection breaks":         {createError: io.ErrUnexpectedEOF, createTime: 3 * time.Minute, wantCode: http.StatusBadGateway, wantMessage: "could not make", wantTime: 3 * time.Minute},
		"the node never finishes":       {createTime: 2 * testRunBudget, wantCode: http.StatusGatewayTimeout, wantMessage: "in time", wantTime: testRunBudget},
		"the node commits to nothing":   {createBody: `{"id":"c0de","request":` + madeCat + `}`, wantCode: http.StatusBadGateway, wantMessage: "could not make"},
		"fewer steps than asked":        {body: strings.Replace(catVideo, `"fps":24`, `"fps":24,"num_inference_steps":40`, 1), createBody: madeAnswer(strings.Replace(madeCat, `"seed":7`, `"seed":7,"num_inference_steps":1`, 1)), wantCode: http.StatusBadGateway, wantMessage: "could not make", wantLogged: "num_inference_steps"},
		"the node forgets the video":    {createBody: madeAnswer(madeCat), downloadStatus: 404, wantCode: http.StatusBadGateway, wantMessage: "does not know", wantDownloads: 1},
		"the file never arrives whole":  {createBody: madeAnswer(madeCat), breaksDownload: true, wantCode: http.StatusBadGateway, wantMessage: "could not make", wantDownloads: maxDownloadTries, wantTime: (maxDownloadTries - 1) * downloadPause},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				scripted := &mlNode{createBody: testCase.createBody, createTime: testCase.createTime, downloadStatus: testCase.downloadStatus}
				if testCase.createStatus != 0 {
					scripted.createStatuses = []int{testCase.createStatus}
				}
				if testCase.createError != nil {
					scripted.createErrors = []error{testCase.createError}
				}
				if testCase.breaksDownload {
					scripted.brokenDownloads = maxDownloadTries
				}
				directory := t.TempDir()
				runner, library := newTestRunner(t, scripted, directory, 1)
				runner.Limit = testRunBudget
				hostLog := captureLog(t)
				task := catTask(7)
				wantCreates := []string{testEndpoint}
				if testCase.body != "" {
					task.Body = []byte(testCase.body)
				}
				if testCase.createBody == "" && testCase.createError == nil && testCase.createTime == 0 {
					wantCreates = nil
				}
				started := time.Now()

				answer, err := runner.Generate(testContext(t), task, lockTestNode)

				require.NoError(t, err)
				require.Equal(t, testCase.wantTime, time.Since(started))
				require.Zero(t, answer.Tokens)
				require.True(t, IsFailure(answer.Response))
				failure := decodeResponse(t, answer).Error
				require.Equal(t, testCase.wantCode, failure.Code)
				require.Contains(t, failure.Message, testCase.wantMessage)
				require.NotContains(t, failure.Message, testEndpoint)
				require.Contains(t, hostLog.String(), testCase.wantLogged)
				if testCase.hiddenWords != "" {
					require.NotContains(t, failure.Message, testCase.hiddenWords)
					require.NotContains(t, hostLog.String(), testCase.hiddenWords)
					require.Contains(t, hostLog.String(), "escrow_id=42 nonce=7")
				}
				require.NotContains(t, hostLog.String(), "a cat")
				state, err := library.State(testEscrow, 7)
				require.NoError(t, err)
				require.Equal(t, State{Status: StatusFailed, Error: failure}, state)
				requireKeptFiles(t, directory, "42-7.json")
				require.Equal(t, wantCreates, scripted.creates())
				require.Len(t, scripted.downloads, testCase.wantDownloads)
				require.Zero(t, library.running, "the place is free again")
			})
		})
	}
}

// Test flow:
//  1. Generate a video that takes six hours: without a limit, with a limit it keeps, with one it does not, and in a session that ends on the way.
//  2. Assert the first two are made, and the others end at that moment with a timeout at no cost.
func TestAVideoEndsOnlyAtItsLimitOrWithItsSession(t *testing.T) {
	const createTime = 6 * time.Hour
	for name, testCase := range map[string]struct {
		limit, sessionEndsAfter time.Duration
		wantTime                time.Duration
		isMade                  bool
	}{
		"no limit":          {wantTime: createTime, isMade: true},
		"a limit it keeps":  {limit: createTime + time.Hour, wantTime: createTime, isMade: true},
		"a limit it breaks": {limit: time.Hour, wantTime: time.Hour},
		"the session ends":  {sessionEndsAfter: 10 * time.Minute, wantTime: 10 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				scripted := finishingNode()
				scripted.createTime = createTime
				runner, _ := newTestRunner(t, scripted, t.TempDir(), 1)
				runner.Limit = testCase.limit
				task := catTask(7)
				if testCase.sessionEndsAfter > 0 {
					sessionEnded := make(chan struct{})
					time.AfterFunc(testCase.sessionEndsAfter, func() { close(sessionEnded) })
					task.SessionEnded = sessionEnded
				}
				started := time.Now()

				answer, err := runner.Generate(testContext(t), task, lockTestNode)

				require.NoError(t, err)
				require.Equal(t, testCase.wantTime, time.Since(started))
				require.Equal(t, testCase.isMade, answer.Tokens > 0)
				require.Equal(t, testCase.isMade, !IsFailure(answer.Response))
				if !testCase.isMade {
					require.Equal(t, http.StatusGatewayTimeout, decodeResponse(t, answer).Error.Code)
				}
			})
		})
	}
}

// Test flow:
//  1. Give the video to a node that cannot be reached, and to one that answers 503.
//  2. Assert the next node makes it, once, and the file comes from that node.
func TestAVideoNoNodeBeganMovesToTheNextNode(t *testing.T) {
	for name, scripted := range map[string]*mlNode{
		"a failed dial": {createBody: madeAnswer(madeCat), createErrors: []error{&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}}},
		"no backend":    {createBody: madeAnswer(madeCat), createStatuses: []int{http.StatusServiceUnavailable}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runner, _ := newTestRunner(t, scripted, t.TempDir(), 1)

				answer, err := runner.Generate(testContext(t), catTask(7), lockTestNode)

				require.NoError(t, err)
				require.EqualValues(t, 108_000, answer.Tokens)
				require.Equal(t, []string{testEndpoint, nextEndpoint}, scripted.creates())
				require.Equal(t, []string{"GET " + nextEndpoint + "/v1/videos/committed/c0de/content"}, scripted.downloads)
			})
		})
	}
}

// Test flow:
//  1. Ask for videos whose prompts grow six times in JSON: the longest one a record holds, and one character more.
//  2. Assert the first is made and its record is no longer than a gateway reads.
//  3. Assert the second is refused at no cost before any node is asked.
func TestARecordIsNeverLongerThanAGatewayReads(t *testing.T) {
	const escaped = `\u003c`
	spare := maxRecordSize - recordReserve - len(mustEncode(t, Request{Model: "m", Width: 1280, Height: 720, Seconds: 5, FPS: 24, MaxTokens: 108_000}))
	longest := spare / len(escaped)
	for name, testCase := range map[string]struct {
		length int
		isMade bool
	}{"longest": {longest, true}, "too long": {longest + 1, false}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				prompt := strings.Repeat("<", testCase.length)
				scripted := &mlNode{createBody: madeAnswer(strings.Replace(madeCat, "a cat", prompt, 1))}
				runner, _ := newTestRunner(t, scripted, t.TempDir(), 1)
				task := catTask(7)
				task.Body = []byte(strings.Replace(catVideo, "a cat", prompt, 1))

				answer, err := runner.Generate(testContext(t), task, lockTestNode)

				require.NoError(t, err)
				if testCase.isMade {
					require.EqualValues(t, 108_000, answer.Tokens)
					require.LessOrEqual(t, len(answer.Response), maxRecordSize)
					return
				}
				require.Zero(t, answer.Tokens)
				require.Equal(t, http.StatusBadRequest, decodeResponse(t, answer).Error.Code)
				require.Empty(t, scripted.creates())
			})
		})
	}
}

func mustEncode(t *testing.T, request Request) []byte {
	t.Helper()
	encoded, err := json.Marshal(request)
	require.NoError(t, err)
	return encoded
}

// Test flow:
//  1. Describe a final download error that the file handling wrapped in a path.
//  2. Assert the owner gets the reason without the path.
func TestAFailedDownloadNamesNoPath(t *testing.T) {
	kept := errors.Join(fmt.Errorf("keep a video file: %w", errVideoEmpty), errors.New("remove /data/videos/42-7.mp4"))

	failure := describeFailure(context.Background(), kept)

	require.Equal(t, http.StatusBadGateway, failure.Code)
	require.Equal(t, errVideoEmpty.Error(), failure.Message)
}

// Test flow:
//  1. Fill the host's only place with a video the node works on for ten minutes.
//  2. Assert the next one is refused at no cost, never reaches the node and its owner can read why, while the running one reads as in progress.
//  3. Let the first finish and assert the place is free.
func TestAHostMakesNoMoreVideosAtOnceThanItsLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scripted := finishingNode()
		scripted.createTime = 10 * time.Minute
		runner, library := newTestRunner(t, scripted, t.TempDir(), 1)
		first := make(chan error, 1)
		go func() {
			_, err := runner.Generate(testContext(t), catTask(1), lockTestNode)
			first <- err
		}()
		synctest.Wait()
		state, err := library.State(testEscrow, 1)
		require.NoError(t, err)
		require.Equal(t, State{Status: StatusInProgress}, state)
		require.ErrorIs(t, library.Delete(testEscrow, 1), ErrStillRunning)

		second, err := runner.Generate(testContext(t), catTask(2), lockTestNode)
		require.NoError(t, err)
		require.Zero(t, second.Tokens)
		refusal := decodeResponse(t, second).Error
		require.Equal(t, http.StatusTooManyRequests, refusal.Code)
		state, err = library.State(testEscrow, 2)
		require.NoError(t, err)
		require.Equal(t, State{Status: StatusFailed, Error: refusal}, state)
		require.Len(t, scripted.creates(), 1)

		require.NoError(t, <-first)
		third, err := runner.Generate(testContext(t), catTask(3), lockTestNode)
		require.NoError(t, err)
		require.NotZero(t, third.Tokens)
	})
}

// Test flow:
//  1. Leave a job on disk as a stopped process does: the node has committed to the video, and its file is not here yet.
//  2. Assert a new process reports it as interrupted, then downloads it without asking for a second video, even with no free place.
//  3. Assert the record is the one an undisturbed run signs, and that the video is as old as the node's answer and not as its download.
func TestARestartedHostFetchesTheFinishedVideo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scripted := finishingNode()
		undisturbed, _ := newTestRunner(t, finishingNode(), t.TempDir(), 1)
		want, err := undisturbed.Generate(testContext(t), catTask(7), lockTestNode)
		require.NoError(t, err)
		runner, library := newTestRunner(t, scripted, t.TempDir(), 0)
		leaveJob(t, library, committedCat(), time.Now().Add(-2*watcherTimeout))

		state, err := library.State(testEscrow, 7)
		require.NoError(t, err)
		require.Equal(t, State{Status: StatusInterrupted}, state)

		answer, err := runner.Generate(testContext(t), resumedCatTask(7), lockTestNode)
		require.NoError(t, err)
		require.Equal(t, want, answer)
		require.Empty(t, scripted.creates())
		for made, age := range map[*Runner]time.Duration{undisturbed: 0, runner: 2 * watcherTimeout} {
			madeAt, err := made.MadeAt(testEscrow, 7)
			require.NoError(t, err)
			require.Equal(t, age, time.Since(madeAt))
		}
	})
}

// Test flow:
//  1. Leave a job whose process stopped before the node committed to the video, on a host with no free place.
//  2. Assert the video fails at no cost and no node is asked: it may still be making the first one.
func TestAVideoLostInARestartIsNotStartedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scripted := finishingNode()
		runner, library := newTestRunner(t, scripted, t.TempDir(), 0)
		leaveJob(t, library, nil, time.Now().Add(-2*watcherTimeout))

		answer, err := runner.Generate(testContext(t), resumedCatTask(7), lockTestNode)

		require.NoError(t, err)
		require.Zero(t, answer.Tokens)
		require.Equal(t, http.StatusBadGateway, decodeResponse(t, answer).Error.Code)
		require.Empty(t, scripted.creates())
	})
}

// Test flow:
//  1. Send again a nonce whose video another process of this host is still generating, and one nobody here began.
//  2. Assert neither gives an answer, so the host never signs two finishes for one video.
func TestAVideoOfAnotherProcessIsLeftAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scripted := finishingNode()
		runner, library := newTestRunner(t, scripted, t.TempDir(), 1)
		leaveJob(t, library, nil, time.Now())

		state, err := library.State(testEscrow, 7)
		require.NoError(t, err)
		require.Equal(t, StatusInProgress, state.Status)
		for _, nonce := range []uint64{7, 8} {
			_, err := runner.Generate(testContext(t), resumedCatTask(nonce), lockTestNode)
			require.ErrorIs(t, err, ErrNotStarted)
		}
		require.Empty(t, scripted.creates())
		require.Empty(t, scripted.downloads)
	})
}

// Test flow:
//  1. Leave a job the ML node finished whose files are older than the retention, and resume it.
//  2. Assert the video is delivered: the clean-up spares the job that was just resumed.
func TestAResumedVideoOutlivesItsRetention(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		directory := t.TempDir()
		runner, library := newTestRunner(t, finishingNode(), directory, 1)
		leaveJob(t, library, committedCat(), time.Now().Add(-2*time.Hour))

		answer, err := runner.Generate(testContext(t), resumedCatTask(7), lockTestNode)

		require.NoError(t, err)
		require.NotZero(t, answer.Tokens)
		requireKeptFiles(t, directory, "42-7.json", "42-7.mp4")
	})
}

func committedCat() *committed {
	return &committed{Request: json.RawMessage(madeCat), Commitment: Commitment{ID: "c0de", Root: "beef"}}
}

func leaveJob(t *testing.T, library *Library, made *committed, touchedAt time.Time) {
	t.Helper()
	key := videoKey{testEscrow, 7}
	require.NoError(t, library.save(key, job{
		Endpoint: testEndpoint, Committed: made, MadeAt: touchedAt, Deadline: time.Now().Add(testRunBudget),
		State: State{Status: StatusInProgress},
	}))
	require.NoError(t, os.Chtimes(library.path(key, jobSuffix), touchedAt, touchedAt))
}

// Test flow:
//  1. Let a run spend ten minutes waiting for a free node, another ten minutes in the one call that makes the video, and another on one download.
//  2. Halfway, assert the video does not look abandoned and another process of the host leaves it alone.
//  3. Assert it is made once.
func TestALongStepDoesNotLookAbandoned(t *testing.T) {
	const longStep = 10 * time.Minute
	for name, testCase := range map[string]struct {
		waitForNode, createTime, downloadTime time.Duration
		wantStatus                            Status
	}{
		"waiting for a node": {waitForNode: longStep, wantStatus: StatusQueued},
		"generating":         {createTime: longStep, wantStatus: StatusInProgress},
		"downloading":        {downloadTime: longStep, wantStatus: StatusInProgress},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				scripted := finishingNode()
				scripted.createTime, scripted.downloadTime = testCase.createTime, testCase.downloadTime
				directory := t.TempDir()
				runner, _ := newTestRunner(t, scripted, directory, 1)
				otherProcess, library := newTestRunner(t, scripted, directory, 1)
				first := make(chan error, 1)
				go func() {
					_, err := runner.Generate(testContext(t), catTask(7), func(ctx context.Context, run func(string) (*http.Response, error)) (*http.Response, error) {
						time.Sleep(testCase.waitForNode)
						return lockTestNode(ctx, run)
					})
					first <- err
				}()
				time.Sleep(longStep / 2)

				state, err := library.State(testEscrow, 7)
				require.NoError(t, err)
				require.Equal(t, testCase.wantStatus, state.Status)
				_, err = otherProcess.Generate(testContext(t), resumedCatTask(7), lockTestNode)
				require.ErrorIs(t, err, ErrNotStarted)

				require.NoError(t, <-first)
				require.Len(t, scripted.creates(), 1)
				requireKeptFiles(t, directory, "42-7.json", "42-7.mp4")
			})
		})
	}
}

// Test flow:
//  1. Break off the first two downloads of a finished video.
//  2. Assert the third is kept whole, without a second video or a partial file.
func TestABrokenDownloadIsTriedAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scripted := finishingNode()
		scripted.brokenDownloads = 2
		directory := t.TempDir()
		runner, _ := newTestRunner(t, scripted, directory, 1)

		answer, err := runner.Generate(testContext(t), catTask(7), lockTestNode)

		require.NoError(t, err)
		require.EqualValues(t, len(movie), decodeResponse(t, answer).Bytes)
		require.Len(t, scripted.creates(), 1)
		requireKeptFiles(t, directory, "42-7.json", "42-7.mp4")
	})
}

// Test flow:
//  1. Take the video directory away while the node makes the video.
//  2. Assert the video fails at no cost, without the path in its reason and without a second video.
func TestAVideoTheHostCannotRecordCostsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scripted := finishingNode()
		directory := t.TempDir()
		scripted.onCreate = func() { _ = os.RemoveAll(directory) }
		runner, _ := newTestRunner(t, scripted, directory, 1)

		answer, err := runner.Generate(testContext(t), catTask(7), lockTestNode)

		require.NoError(t, err)
		require.Zero(t, answer.Tokens)
		require.NotContains(t, decodeResponse(t, answer).Error.Message, directory)
		require.Len(t, scripted.creates(), 1)
	})
}

// Test flow:
//  1. Write one file twice at the same time, as two processes of a host may.
//  2. Assert the later one is kept whole and no partial file is left, also after a write that fails.
func TestTwoWritersOfOneFileDoNotMix(t *testing.T) {
	directory := t.TempDir()
	library, err := NewLibrary(directory, 1, time.Hour)
	require.NoError(t, err)
	path := library.path(videoKey{testEscrow, 7}, fileSuffix)
	write := func(content string) func(io.Writer) (int64, error) {
		return func(file io.Writer) (int64, error) {
			written, err := io.WriteString(file, content)
			return int64(written), err
		}
	}

	_, err = library.replace(path, func(file io.Writer) (int64, error) {
		_, innerErr := library.replace(path, write("the other process"))
		require.NoError(t, innerErr)
		return write(movie)(file)
	})
	require.NoError(t, err)
	_, err = library.replace(path, func(io.Writer) (int64, error) { return 0, errors.New("broke off") })
	require.ErrorContains(t, err, "broke off")

	kept, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, movie, string(kept))
	requireKeptFiles(t, directory, "42-7.mp4")
}

// Test flow:
//  1. Keep two finished videos, age the files of one past the retention and make a third video.
//  2. Assert the new run removed the expired one only, and the owner can delete the others.
func TestVideosLeaveTheDisk(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		directory := t.TempDir()
		runner, library := newTestRunner(t, finishingNode(), directory, 1)
		makeVideo := func(nonce uint64) {
			_, err := runner.Generate(testContext(t), catTask(nonce), lockTestNode)
			require.NoError(t, err)
		}
		makeVideo(1)
		makeVideo(2)
		expired := time.Now().Add(-2 * time.Hour)
		for _, suffix := range []string{jobSuffix, fileSuffix} {
			require.NoError(t, os.Chtimes(library.path(videoKey{testEscrow, 1}, suffix), expired, expired))
		}

		makeVideo(3)

		_, err := library.State(testEscrow, 1)
		require.ErrorIs(t, err, ErrNotFound)
		requireKeptFiles(t, directory, "42-2.json", "42-2.mp4", "42-3.json", "42-3.mp4")
		require.NoError(t, library.Delete(testEscrow, 2))
		require.NoError(t, library.Delete(testEscrow, 3))
		require.ErrorIs(t, library.Delete(testEscrow, 2), ErrNotFound)
		requireKeptFiles(t, directory)
	})
}

// Test flow:
//  1. Read a node's error message in the shapes vLLM and FastAPI send, and a very long one.
//  2. Assert the text is found and cut.
func TestTheNodesOwnWordsReachTheOwner(t *testing.T) {
	for body, want := range map[string]string{
		`{"error":{"message":"bad size"}}`: "bad size",
		`{"message":"bad size"}`:           "bad size",
		`{"detail":"bad size"}`:            "bad size",
		`{"detail":[{"loc":["size"]}]}`:    `[{"loc":["size"]}]`,
		`{"detail":null}`:                  "",
		`<html>`:                           "",
		`{"detail":"` + strings.Repeat("я", maxMessageLength+1) + `"}`: strings.Repeat("я", maxMessageLength),
	} {
		require.Equal(t, want, readNodeMessage(strings.NewReader(body)))
	}
}
