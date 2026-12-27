package user

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"common/completionapi"
	"devshard/internal/testutil"
	"devshard/types"
)

// Test flow:
//  1. Start an inference and queue the host's Finish over a cut stream.
//  2. Claim the miss with verifiers that pass it, then with verifiers that refuse it.
//  3. Assert a passed claim counts one miss at no cost with a full refund, and a refused one leaves the record finished and paid.
func TestHandleErrorMiss_OnAnUnfinishedAnswer(t *testing.T) {
	payload, err := json.Marshal(completionapi.SerializedStreamedResponse{Events: []string{`data: {"choices":[{"index":0,"delta":{"content":"Hi"}}]}`}})
	require.NoError(t, err)

	for _, passes := range []bool{true, false} {
		session, hosts, _ := setupSession(t, 3, 100000, 10)
		balanceBefore := session.StateMachine().SnapshotState().Balance
		nonce, execIdx := startConfirmForErrorMiss(t, session, hosts, InferenceParams{
			Model: "llama", Prompt: testutil.TestPrompt,
			InputLength: 100, MaxTokens: testutil.TestMaxTokens, StartedAt: 1000,
		})
		sum := sha256.Sum256(payload)
		msg := &types.MsgFinishInference{
			InferenceId: nonce, ResponseHash: sum[:], ServedHash: testutil.TestServedHash,
			InputTokens: 100, OutputTokens: 10, ExecutorSlot: uint32(execIdx), EscrowId: "escrow-1",
		}
		msg.ProposerSig = testutil.SignProposerTx(t, hosts[execIdx], msg)
		finishTx := &types.DevshardTx{Tx: &types.DevshardTx_FinishInference{FinishInference: msg}}
		session.mu.Lock()
		session.addPendingTx(finishTx)
		session.nonceStates[nonce].finished = true
		session.mu.Unlock()
		if passes {
			wrapApplyingErrorMissVerifiers(session, hosts)
		} else {
			for i, c := range session.clients {
				session.clients[i] = &timeoutVoteClient{HostClient: c, mockTimeoutVerifier: &mockTimeoutVerifier{accept: false, slotIdx: i, group: session.group}}
			}
		}

		result, err := session.HandleErrorMiss(context.Background(), nonce, MarshalFinishTx([]*types.DevshardTx{finishTx}, nonce), payload)

		require.Equal(t, passes, result.Accepted, "%v", err)
		if !passes {
			require.NoError(t, session.SendPendingDiff(context.Background()))
		}
		st := session.StateMachine().SnapshotState()
		record, stats := st.Inferences[nonce], st.HostStats[uint32(execIdx)]
		if passes {
			require.Equal(t, types.StatusTimedOut, record.Status)
			require.Equal(t, uint32(1), stats.Missed)
			require.Zero(t, stats.Cost)
			require.Equal(t, balanceBefore, st.Balance, "the user is refunded in full")
		} else {
			require.Equal(t, types.StatusFinished, record.Status)
			require.Zero(t, stats.Missed)
			require.NotZero(t, stats.Cost)
			require.Less(t, st.Balance, balanceBefore)
		}
	}
}
