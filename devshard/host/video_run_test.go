package host

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"devshard"
	"devshard/internal/testutil"
	"devshard/signing"
	"devshard/types"
)

const (
	videoPrompt      = `{"model":"llama","prompt":"a cat"}`
	otherVideoPrompt = `{"model":"llama","prompt":"a dog"}`
	videoInference   = uint64(1)
)

func hashOf(t *testing.T, prompt string) []byte {
	t.Helper()
	hash, err := devshard.CanonicalPromptHash([]byte(prompt))
	require.NoError(t, err)
	return hash
}

// Test flow:
//  1. Vote on the timeout of a started record in both phases, with an executor that proves a video, a text or nothing, or that hands over a finish.
//  2. Assert a timeout is refused for the record's own video while the session is active, however its JSON is spelled, and for a finish in any phase.
//  3. Assert a record younger than the timeout never gets one, but its executor is asked for the finish once the session has left the active phase.
func TestAVoterRefusesATimeoutOnlyForAProvenVideo(t *testing.T) {
	const age = int64(10)
	group := newEvidenceGroup(t)
	for name, testCase := range map[string]struct {
		committed, answered string
		askError            error
		isFinalizing        bool
		isYoung, hasFinish  bool
		wantTimeout         bool
		wantAsked           bool
	}{
		"the record's video":            {committed: videoPrompt, answered: videoPrompt, wantAsked: true},
		"the same video spelled apart":  {committed: videoPrompt, answered: ` {"prompt": "a cat", "model": "llama"}`, wantAsked: true},
		"another video":                 {committed: videoPrompt, answered: otherVideoPrompt, wantTimeout: true, wantAsked: true},
		"a text":                        {committed: string(testutil.TestPrompt), answered: string(testutil.TestPrompt), wantTimeout: true, wantAsked: true},
		"nothing":                       {committed: videoPrompt, wantTimeout: true, wantAsked: true},
		"no answer":                     {committed: videoPrompt, answered: videoPrompt, askError: errors.New("unreachable"), wantTimeout: true, wantAsked: true},
		"a video after the session":     {committed: videoPrompt, answered: videoPrompt, isFinalizing: true, wantTimeout: true, wantAsked: true},
		"young":                         {committed: videoPrompt, isYoung: true},
		"young after the session":       {committed: videoPrompt, isYoung: true, isFinalizing: true, wantAsked: true},
		"young and finished after it":   {committed: videoPrompt, isYoung: true, isFinalizing: true, hasFinish: true, wantAsked: true},
		"overdue and finished after it": {committed: videoPrompt, isFinalizing: true, hasFinish: true, wantAsked: true},
	} {
		t.Run(name, func(t *testing.T) {
			state := stateWithStarted(videoInference, 1)
			state.Phase = types.PhaseActive
			if testCase.isFinalizing {
				state.Phase = types.PhaseFinalizing
			}
			record := state.Inferences[videoInference]
			record.PromptHash = hashOf(t, testCase.committed)
			executor := &mockExecutorClient{challengeVideo: []byte(testCase.answered), challengeReceiptErr: testCase.askError}
			if testCase.hasFinish {
				executor.challengeMempool = []*types.DevshardTx{signedFinish(t, group.signers[1], state.EscrowID, videoInference, 1)}
			}
			now := deadlinePassedExecution(state, videoInference)
			if testCase.isYoung {
				now = record.ConfirmedAt + age
			}
			pool := NewMempool()

			accept, err := VerifyExecutionTimeout(t.Context(), state, videoInference, record, nil, executor, pool, group.sm, state.Config, now)

			require.NoError(t, err)
			require.Equal(t, testCase.wantTimeout, accept)
			require.Equal(t, testCase.wantAsked, len(executor.challengePages) > 0)
			require.Equal(t, testCase.hasFinish, len(pool.Txs()) > 0)
		})
	}
}

// hangingExecutor takes the challenge and answers only when the caller gives up.
type hangingExecutor struct{ mockExecutorClient }

func (h *hangingExecutor) ChallengeReceipt(ctx context.Context, _ uint64, _ *InferencePayload, _ []types.Diff) ([]byte, []*types.DevshardTx, []byte, error) {
	<-ctx.Done()
	return nil, nil, nil, ctx.Err()
}

// Test flow:
//  1. On a fake clock, vote on an overdue video whose executor hangs, for a caller that waits three minutes, in both phases.
//  2. Assert the vote is there after a minute once the session has left the active phase, which is longer than an honest executor waits for its run to end.
//  3. Assert an active session still gives the executor all the time the caller has.
func TestAHangingExecutorCannotHoldBackTheVoteAfterTheSession(t *testing.T) {
	const callerWait = 3 * time.Minute
	require.Greater(t, endedSessionWait, videoEndWait)
	for phase, want := range map[types.SessionPhase]time.Duration{types.PhaseFinalizing: time.Minute, types.PhaseActive: callerWait} {
		synctest.Test(t, func(t *testing.T) {
			state := stateWithStarted(videoInference, 1)
			state.Phase = phase
			ctx, cancel := context.WithTimeout(t.Context(), callerWait)
			defer cancel()
			asked := time.Now()

			accept, err := VerifyExecutionTimeout(ctx, state, videoInference, state.Inferences[videoInference], nil, &hangingExecutor{}, nil, nil, state.Config, deadlinePassedExecution(state, videoInference))

			require.NoError(t, err)
			require.True(t, accept)
			require.Equal(t, want, time.Since(asked))
		})
	}
}

// Test flow:
//  1. Open the execution context of a video and of a text on one host.
//  2. Assert only the text has a deadline, and only the video is shown to a voter, until it is released.
func TestOnlyATextRunsAgainstADeadline(t *testing.T) {
	hosts := []*signing.Secp256k1Signer{testutil.MustGenerateKey(t), testutil.MustGenerateKey(t)}
	h := newTestHost(t, 1, hosts, testutil.MustGenerateKey(t), 100_000, 10)
	const textInference = videoInference + 1

	videoContext, endVideo := h.ExecutionContext(t.Context(), &devshard.ExecuteRequest{InferenceID: videoInference, Prompt: []byte(videoPrompt)})
	defer endVideo()
	textContext, endText := h.ExecutionContext(t.Context(), &devshard.ExecuteRequest{InferenceID: textInference, Prompt: testutil.TestPrompt})
	defer endText()

	_, hasDeadline := videoContext.Deadline()
	require.False(t, hasDeadline)
	deadline, hasDeadline := textContext.Deadline()
	require.True(t, hasDeadline)
	require.WithinDuration(t, time.Now().Add(h.executionBudget()), deadline, time.Minute)
	require.JSONEq(t, videoPrompt, string(h.VideoRequest(t.Context(), videoInference)))
	require.Nil(t, h.VideoRequest(t.Context(), textInference))
	h.ReleaseExecution(videoInference)
	require.Nil(t, h.VideoRequest(t.Context(), videoInference))
}

// Test flow:
//  1. Start a video, then take the host out of the active phase by a request, by a record another process stored, or by opening the host on such a state first.
//  2. Assert the video is told that its session ended, once, also when more diffs follow.
//  3. Ask for the video as a voter; assert the call waits for the run, returns no video, and returns at once after the run is over.
//  4. Assert the call gives up after its bound when the run never ends.
func TestAVideoEndsWhenItsSessionLeavesTheActivePhase(t *testing.T) {
	const runEnd = 5 * time.Second
	for name, testCase := range map[string]struct {
		isStored, isReopened bool
		isStuck              bool
		wantWait             time.Duration
	}{
		"by a request":         {wantWait: runEnd},
		"by a stored record":   {isStored: true, wantWait: runEnd},
		"before the host open": {isReopened: true, wantWait: runEnd},
		"a stuck run":          {isStuck: true, wantWait: videoEndWait},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				hosts := []*signing.Secp256k1Signer{testutil.MustGenerateKey(t), testutil.MustGenerateKey(t)}
				user := testutil.MustGenerateKey(t)
				h, twin := newTestHost(t, 1, hosts, user, 100_000, 10), newTestHost(t, 1, hosts, user, 100_000, 10)
				finalize := testutil.SignDiff(t, user, "escrow-1", 1, []*types.DevshardTx{{Tx: &types.DevshardTx_FinalizeRound{FinalizeRound: &types.MsgFinalizeRound{}}}})
				next := testutil.SignDiff(t, user, "escrow-1", 2, nil)
				applied, err := twin.HandleRequest(t.Context(), HostRequest{Diffs: []types.Diff{finalize}})
				require.NoError(t, err)
				if testCase.isReopened {
					h, err = NewHost(twin.sm, hosts[1], twin.engine, "escrow-1", testutil.MakeGroup(hosts), nil, WithGrace(10))
					require.NoError(t, err)
				}
				job := &devshard.ExecuteRequest{InferenceID: videoInference, Prompt: []byte(videoPrompt)}
				_, end := h.ExecutionContext(t.Context(), job)
				defer end()

				switch {
				case testCase.isReopened:
				case testCase.isStored:
					requireOpen(t, job.SessionEnded)
					h.mu.Lock()
					err = h.applyDurableRecordLocked(types.DiffRecord{Diff: finalize, StateHash: applied.StateHash})
					h.mu.Unlock()
					require.NoError(t, err)
				default:
					requireOpen(t, job.SessionEnded)
					_, err = h.HandleRequest(t.Context(), HostRequest{Diffs: []types.Diff{finalize}})
					require.NoError(t, err)
				}
				select {
				case <-job.SessionEnded:
				default:
					t.Fatal("the video was not told that its session ended")
				}
				_, err = h.HandleRequest(t.Context(), HostRequest{Diffs: []types.Diff{next}})
				require.NoError(t, err)
				if !testCase.isStuck {
					time.AfterFunc(runEnd, func() { h.ReleaseExecution(videoInference) })
				}
				asked := time.Now()
				require.Nil(t, h.VideoRequest(t.Context(), videoInference))
				require.Equal(t, testCase.wantWait, time.Since(asked))
			})
		})
	}
}

func requireOpen(t *testing.T, sessionEnded <-chan struct{}) {
	t.Helper()
	select {
	case <-sessionEnded:
		t.Fatal("the session ended too early")
	default:
	}
}
