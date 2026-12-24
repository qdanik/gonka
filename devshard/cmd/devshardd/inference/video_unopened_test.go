package inference

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"testing"
	"testing/synctest"
	"time"

	"connectrpc.com/connect"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"common/chain"
	mlnodeclient "common/nodemanager"
	nmgen "common/nodemanager/gen"
	devshardpkg "devshard"
	"devshard/bridge"
	"devshard/cmd/devshardd/video"
	"devshard/internal/testutil"
	"devshard/observability"
	"devshard/transport"
)

func answerStep(status int, body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

// cutStep sends one step only in part, and breaks the connection off or ends it.
func cutStep(step string, isAborted bool) http.HandlerFunc {
	whole := stepMessage(bytes.Repeat([]byte("w"), 100_000))
	return func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("step") != step {
			_, _ = w.Write(whole)
			return
		}
		_, _ = w.Write(whole[:50_000])
		if isAborted {
			_ = http.NewResponseController(w).Flush()
			panic(http.ErrAbortHandler)
		}
	}
}

// Test flow:
//  1. Let the executor fail to open or reveal its video in every way, near the end of the votes and with invalid votes for a wrong step off, which the plugin would find right.
//  2. Assert one invalid vote with the reason of its own, the ML node given back as healthy and the validation credit kept.
func TestAnExecutorThatOpensNothingLosesTheVote(t *testing.T) {
	for name, duel := range map[string]videoDuel{
		"the executor lost the record":   {executorNode: answerStep(http.StatusNotFound, "")},
		"the executor's node is away":    {executorNode: answerStep(http.StatusServiceUnavailable, "")},
		"another round is open":          {executorNode: answerStep(http.StatusConflict, "")},
		"the opening breaks off":         {executorNode: cutStep("open", true)},
		"the opening ends early":         {executorNode: cutStep("open", false)},
		"the reveal breaks off":          {executorNode: cutStep("reveal", true)},
		"the reveal ends early":          {executorNode: cutStep("reveal", false)},
		"the opening is no message":      {executorNode: answerStep(http.StatusOK, "\x00\x00\x00\x02no")},
		"the opening is empty":           {executorNode: answerStep(http.StatusOK, "")},
		"the executor's host opens none": {isOldExecutor: true},
	} {
		t.Run(name, func(t *testing.T) {
			duel.openTimeLeft = lastTriesTime / 2

			got := duel.run(t)

			require.NoError(t, got.err)
			require.Equal(t, []bool{false}, got.votes)
			require.Equal(t, videoNotOpenedReason, got.verdict.Reason)
			require.Equal(t, []nmgen.ReleaseOutcome{nmgen.ReleaseOutcome_SUCCESS}, got.released)
			require.Equal(t, 1, got.credits)
		})
	}
}

// Test flow:
//  1. Let an executor whose ML node has dropped the steps be asked for a video it made over three hours ago, and for one its host keeps nothing about, early and near the end of the votes.
//  2. Assert the check ends each time without a vote, a further try or a mark on the checking ML node.
func TestAVideoTooOldToOpenGetsNoVote(t *testing.T) {
	makeOld := func(t *testing.T, path string) {
		job, err := os.ReadFile(path)
		require.NoError(t, err)
		madeAt := regexp.MustCompile(`"made_at":"[^"]+"`)
		require.Regexp(t, madeAt, string(job))
		old := time.Now().Add(-3*time.Hour - time.Minute).Format(time.RFC3339Nano)
		require.NoError(t, os.WriteFile(path, madeAt.ReplaceAll(job, []byte(`"made_at":"`+old+`"`)), 0o600))
	}
	forget := func(t *testing.T, path string) { require.NoError(t, os.Remove(path)) }
	for name, changeJob := range map[string]func(*testing.T, string){"old": makeOld, "unknown": forget} {
		for _, left := range []time.Duration{2 * lastTriesTime, lastTriesTime / 2} {
			t.Run(name+", left "+left.String(), func(t *testing.T) {
				got := videoDuel{changeJob: changeJob, openTimeLeft: left, executorNode: answerStep(http.StatusNotFound, "")}.run(t)

				require.ErrorIs(t, got.err, devshardpkg.ErrValidationNotComparable)
				require.NotErrorIs(t, got.err, devshardpkg.ErrValidationDeferred)
				require.Equal(t, connect.CodeOutOfRange, connect.CodeOf(got.err))
				require.Empty(t, got.votes)
				require.Equal(t, []nmgen.ReleaseOutcome{nmgen.ReleaseOutcome_SUCCESS}, got.released)
			})
		}
	}
}

// Test flow:
//  1. Let an executor whose record is gone open nothing long before the end of the votes, and after it.
//  2. Assert the first is put off for a part of the last tries' time and the second is given up, both without a vote.
//  3. Let an executor that is away for the first try come back for the second, and assert the video gets the verdict of its step.
func TestASilentExecutorGetsTimeToComeBack(t *testing.T) {
	early := videoDuel{openTimeLeft: 2 * lastTriesTime, executorNode: answerStep(http.StatusNotFound, "")}.run(t)
	require.ErrorIs(t, early.err, devshardpkg.ErrValidationDeferred)
	require.Empty(t, early.votes)
	var deferred *devshardpkg.DeferredValidation
	require.ErrorAs(t, early.err, &deferred)
	require.Positive(t, deferred.Wait)
	require.Less(t, deferred.Wait, lastTriesTime/2)

	late := videoDuel{openTimeLeft: -time.Minute, executorNode: answerStep(http.StatusNotFound, "")}.run(t)
	require.ErrorIs(t, late.err, devshardpkg.ErrValidationNotComparable)
	require.Empty(t, late.votes)

	back := videoDuel{openTimeLeft: 2 * lastTriesTime, isAwayAtFirst: true}.run(t)
	require.ErrorIs(t, back.err, devshardpkg.ErrValidationDeferred)
	require.NoError(t, back.againErr)
	require.True(t, back.again.Valid)
}

// Test flow:
//  1. On a fake clock, let the fetch of a payload fail in several ways, for a video model and for a text model, at several distances from the end of the votes.
//  2. Assert an unreachable executor of a video is put off until the last tries, then loses the vote, and gets none after the end, when the caller stopped or when votes on failed fetches are off.
//  3. Assert this host's own faults never vote, and that text and a payload that does not match are judged at once as ever.
func TestAnUnreachableExecutorOfAVideoGetsTimeToo(t *testing.T) {
	unreachable := connect.NewError(connect.CodeUnavailable, errors.New("down"))
	classified := func(err error) error { return classifyPayloadFetchError(context.Background(), err) }
	stopped, stop := context.WithCancel(t.Context())
	stop()
	for name, testCase := range map[string]struct {
		model      string
		ctx        context.Context
		left       time.Duration
		err        error
		isVoteOff  bool
		wantReason string
		wantErr    error
	}{
		"early":                  {left: lastTriesTime + time.Second, err: classified(unreachable), wantErr: devshardpkg.ErrValidationDeferred},
		"no session, early":      {left: lastTriesTime + time.Second, err: classified(transport.ErrPeerPayloadUnanswered), wantErr: devshardpkg.ErrValidationDeferred},
		"last tries":             {left: lastTriesTime, err: classified(unreachable), wantReason: videoNotOpenedReason},
		"just before the end":    {left: time.Second, err: classified(unreachable), wantReason: videoNotOpenedReason},
		"the end":                {left: 0, err: classified(unreachable), wantErr: devshardpkg.ErrValidationNotComparable},
		"stopped":                {ctx: stopped, left: time.Second, err: classified(unreachable), wantErr: devshardpkg.ErrValidationNotComparable},
		"votes are off":          {left: time.Second, err: classified(unreachable), isVoteOff: true, wantErr: devshardpkg.ErrValidationNotComparable},
		"this host's connection": {left: time.Second, err: classified(transport.ErrPeerNotReady), wantErr: transport.ErrPeerNotReady},
		"another payload":        {left: 2 * lastTriesTime, err: tagExecutorPayloadFault(errors.New("hash")), wantReason: executorPayloadUnavailableReason},
		"text":                   {model: "text", left: 2 * lastTriesTime, err: classified(unreachable), wantReason: executorPayloadUnavailableReason},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				if testCase.model == "" {
					testCase.model = duelModel
				}
				if testCase.ctx == nil {
					testCase.ctx = t.Context()
				}
				end := time.Now().Add(testCase.left)
				validator := &Validator{phase: new(chain.Phase), tapeMode: TapeOff, voteFalseOnFetchFailure: !testCase.isVoteOff,
					fetchPayloads: func(context.Context, devshardpkg.ValidateRequest, string, uint64) ([]byte, []byte, error) {
						return nil, nil, testCase.err
					}}
				validator.UseVideoChecks(VideoChecks{
					Checker:      video.NewChecker(video.NewRelay("http://host"), nil),
					OpenDeadline: func(string, uint64) (time.Time, error) { return end, nil },
				})

				verdict, err := validator.Validate(testCase.ctx, devshardpkg.ValidateRequest{Model: testCase.model})

				require.ErrorIs(t, err, testCase.wantErr)
				if testCase.wantErr != nil {
					require.Nil(t, verdict)
					return
				}
				require.False(t, verdict.Valid)
				require.Equal(t, testCase.wantReason, verdict.Reason)
			})
		})
	}
}

// Test flow:
//  1. Judge an unopened video near the end of the votes when this host closed its own connection, and when it cannot tell the end.
//  2. Assert neither votes and both are tried again.
func TestAnOwnFaultNeverVotesOnAnUnopenedVideo(t *testing.T) {
	unread := errors.New("the session is not loaded")
	for _, testCase := range []struct{ endErr, cause, wantErr error }{
		{nil, transport.ErrPeerNotReady, devshardpkg.ErrValidationDeferred},
		{unread, transport.ErrPeerPayloadUnanswered, unread},
	} {
		validator := &Validator{phase: new(chain.Phase), voteFalseOnFetchFailure: true}
		validator.UseVideoChecks(VideoChecks{OpenDeadline: func(string, uint64) (time.Time, error) {
			return time.Now().Add(lastTriesTime / 2), testCase.endErr
		}})

		verdict, err := validator.judgeUnopenedVideo(t.Context(), devshardpkg.ValidateRequest{}, classifyPayloadFetchError(t.Context(), testCase.cause))

		require.Nil(t, verdict)
		require.ErrorIs(t, err, testCase.wantErr)
		require.NotErrorIs(t, err, devshardpkg.ErrValidationNotComparable)
	}
}

// openDoorBridge is the chain's view of an executor that has an address.
type openDoorBridge struct{ escrowViewBridge }

func (openDoorBridge) GetHostInfo(address string) (*bridge.HostInfo, error) {
	return &bridge.HostInfo{Address: address, URL: "http://executor"}, nil
}

// Test flow:
//  1. Let the executor's host refuse this host's session as settled when it is asked for a step, while the chain says that the escrow is open, and while the chain cannot tell.
//  2. Assert only the first is the executor's fault.
func TestAClosedDoorIsTheExecutorsFault(t *testing.T) {
	for name, testCase := range map[string]struct {
		chain     escrowViewBridge
		wantFault bool
	}{
		"open":       {openEscrow, true},
		"cannot say": {escrowViewBridge{err: errors.New("the chain is down")}, false},
	} {
		t.Run(name, func(t *testing.T) {
			rpc, _ := doorClient(t, always(bridge.ErrEscrowSettled))
			validator := &Validator{bridge: openDoorBridge{testCase.chain}, payloadSigner: testutil.MustGenerateKey(t),
				rpcEndpoints: transport.ParseRPCEndpoints(transport.EndpointPayload),
				payloadRPCs:  map[string]*transport.RPCClient{"executor\x00http://executor\x00escrow-1": rpc}}

			ask, err := validator.executorStep(devshardpkg.ValidateRequest{ExecutorAddress: "executor", EscrowID: "escrow-1"})
			require.NoError(t, err)
			err = ask(t.Context(), nil, nil, nil)

			require.ErrorIs(t, err, video.ErrTryAgain)
			require.Equal(t, testCase.wantFault, errors.Is(classifyPayloadFetchError(t.Context(), err), errExecutorPayloadFault))
		})
	}
}

// Test flow:
//  1. Let a call on an ML node end because the executor did not open its video, with the node manager up and with it down.
//  2. Assert no other node is asked and the validation credit is kept.
func TestAnUnopenedVideoCostsNoCredit(t *testing.T) {
	for name, acquireErr := range map[string]error{"node manager": nil, "cached nodes": status.Error(codes.Unavailable, "down")} {
		t.Run(name, func(t *testing.T) {
			nodes := mlnodeclient.NewManager(time.Hour)
			nodes.Observe(duelModel, "first", "http://first")
			nodes.Observe(duelModel, "second", "http://second")
			engine := newTestEngine(startEngineMLClient(t, &engineMockNM{
				acquireFunc: func(context.Context, *nmgen.AcquireMLNodeRequest) (*nmgen.AcquireMLNodeResponse, error) {
					return &nmgen.AcquireMLNodeResponse{LockId: "lock", NodeId: "first", Endpoint: "http://first"}, acquireErr
				},
			}), nodes, nil)
			engine.earnValidationCredit(t.Context(), duelModel)
			calls := 0

			_, err := engine.doWithLockedNode(t.Context(), observability.PathValidate, duelModel, duelEscrow, func(string) (*http.Response, error) {
				calls++
				return nil, fmt.Errorf("%w: gone", video.ErrNotOpened)
			})

			require.ErrorIs(t, err, video.ErrNotOpened)
			require.Equal(t, 1, calls)
			require.True(t, engine.creditAvailable(duelModel))
		})
	}
}
