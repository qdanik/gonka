package protocol

import (
	"testing"

	"github.com/stretchr/testify/require"

	"devshard/internal/testutil"
	"devshard/signing"
	"devshard/state"
	"devshard/types"
)

const (
	sealedLateHosts       = 5
	sealedLateBalance     = 1_000_000
	firstFinished         = uint64(1)
	textFinished          = uint64(4)
	failedVideoFinished   = uint64(7)
	clockBump             = uint64(10)
	videoClaim            = uint64(40)
	secondsPastEveryGrace = 100_000
)

type sealRun struct {
	*autoSealEnv
	diffs []types.Diff
	nonce uint64
}

func (r *sealRun) apply(t *testing.T, txs ...*types.DevshardTx) {
	t.Helper()
	r.nonce++
	r.diffs = append(r.diffs, applySignedDiffToUserAndHost(t, r.autoSealEnv, r.nonce, txs))
}

func (r *sealRun) startAndConfirm(t *testing.T, id uint64, confirmedAt int64) {
	t.Helper()
	r.apply(t, testutil.StartTx(id))
	signature := testutil.SignExecutorReceipt(t, r.hostSigners[id%sealedLateHosts], r.escrowID, id,
		testutil.TestPromptHash[:], "llama", 100, testutil.TestMaxTokens, 1000, confirmedAt)
	r.apply(t, &types.DevshardTx{Tx: &types.DevshardTx_ConfirmStart{ConfirmStart: &types.MsgConfirmStart{
		InferenceId: id, ExecutorSig: signature, ConfirmedAt: confirmedAt,
	}}})
}

func (r *sealRun) finish(t *testing.T, id, inputTokens, outputTokens uint64) {
	t.Helper()
	r.startAndConfirm(t, id, autoSealTestBaseConfirmedAt)
	message := &types.MsgFinishInference{
		InferenceId: id, ResponseHash: testutil.TestResponseHash, ServedHash: testutil.TestServedHash,
		InputTokens: inputTokens, OutputTokens: outputTokens,
		ExecutorSlot: uint32(id % sealedLateHosts), EscrowId: r.escrowID,
	}
	message.ProposerSig = testutil.SignProposerTx(t, r.hostSigners[id%sealedLateHosts], message)
	r.apply(t, &types.DevshardTx{Tx: &types.DevshardTx_FinishInference{FinishInference: message}})
}

func sweepAfterTheGrace(t *testing.T, firstInputTokens uint64) *sealRun {
	t.Helper()
	run := &sealRun{autoSealEnv: setupAutoSealEnv(t, sealedLateHosts, sealedLateBalance)}
	run.finish(t, firstFinished, firstInputTokens, videoClaim)
	run.finish(t, textFinished, 80, 40)
	run.finish(t, failedVideoFinished, 0, 0)
	run.startAndConfirm(t, clockBump, autoSealTestBaseConfirmedAt+secondsPastEveryGrace)
	for sweep := state.NextAutoSealNonce(run.nonce); run.nonce < sweep; {
		run.apply(t)
	}
	return run
}

// Test flow:
//  1. Finish a made video, a text and a failed video on a user and five hosts, move the state clock far past the grace and run a sweep; the helper compares every state root on the way.
//  2. Do the same with a text in the video's place.
//  3. Expect the video still live, and the text and the failed video sealed at the same nonce in both runs.
//  4. Finalize, and expect the video drained and paid at the settlement.
//  5. Replay all diffs into a fresh state machine and expect the same root.
func TestAFinishedVideoIsSealedOnlyByTheSettlement(t *testing.T) {
	const textInput, videoInput = uint64(80), uint64(0)
	control := sweepAfterTheGrace(t, textInput)
	run := sweepAfterTheGrace(t, videoInput)

	sealed, controlSealed := run.userSM.ExportSealedNonces(), control.userSM.ExportSealedNonces()
	require.Contains(t, controlSealed, firstFinished)
	require.NotContains(t, sealed, firstFinished)
	record, live := run.userSM.GetInference(firstFinished)
	require.True(t, live)
	require.Equal(t, types.StatusFinished, record.Status)
	for _, id := range []uint64{textFinished, failedVideoFinished} {
		require.Contains(t, sealed, id)
		require.Equal(t, controlSealed[id], sealed[id])
	}

	run.apply(t, &types.DevshardTx{Tx: &types.DevshardTx_FinalizeRound{FinalizeRound: &types.MsgFinalizeRound{}}})
	for range sealedLateHosts {
		run.apply(t)
	}
	require.Equal(t, types.PhaseSettlement, run.userSM.Phase())
	require.Contains(t, run.userSM.ExportSealedNonces(), firstFinished)
	require.Equal(t, record.ActualCost, run.userSM.SnapshotState().HostStats[uint32(firstFinished)].Cost)

	config := autoSealTestConfig(sealedLateHosts)
	replay, err := state.NewStateMachine(run.escrowID, config, run.group, sealedLateBalance, run.user.Address(), signing.NewSecp256k1Verifier(),
		testutil.MustMemoryStore(t, run.escrowID, run.user.Address(), config, run.group, sealedLateBalance))
	require.NoError(t, err)
	for _, diff := range run.diffs {
		_, err := replay.ApplyDiff(diff)
		require.NoError(t, err, "nonce %d", diff.Nonce)
	}
	assertSMParity(t, run.userSM, replay, run.nonce)
}
