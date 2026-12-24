package transport

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"devshard"
	"devshard/host"
	"devshard/internal/testutil"
	"devshard/types"
)

type slowToEndEngine struct{ devshard.InferenceEngine }

func (slowToEndEngine) Execute(_ context.Context, request devshard.ExecuteRequest) (*devshard.ExecuteResult, error) {
	<-request.SessionEnded
	time.Sleep(time.Second)
	return &devshard.ExecuteResult{ResponseHash: testutil.TestResponseHash, ServedHash: testutil.TestServedHash}, nil
}

// Test flow:
//  1. Start a video on a host whose engine takes a second to end it; assert a voter is shown the video and no finish.
//  2. Take the session out of the active phase and ask again at once.
//  3. Assert the answer waits for the run and carries its finish: a video that ends during the question is never missing from both.
func TestAVideoThatEndsDuringTheQuestionShowsItsFinish(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const inference = uint64(1)
		prompt := []byte(`{"max_tokens":50,"model":"llama","prompt":"a cat"}`)
		hash, err := devshard.CanonicalPromptHash(prompt)
		require.NoError(t, err)
		env := setupServerEnvEngine(t, slowToEndEngine{}, nil)
		start := testutil.StartTx(inference)
		start.GetStartInference().PromptHash = hash
		start.GetStartInference().InputLength = uint64(len(prompt))
		payload := &host.InferencePayload{Prompt: prompt, Model: "llama", InputLength: uint64(len(prompt)), MaxTokens: testutil.TestMaxTokens, StartedAt: start.GetStartInference().StartedAt}
		receipt, _, err := env.server.host.ChallengeReceipt(t.Context(), inference, payload, []types.Diff{testutil.SignDiff(t, env.userSigner, "escrow-1", 1, []*types.DevshardTx{start})})
		require.NoError(t, err)
		require.NotEmpty(t, receipt)
		ask := func() (videoRequest []byte, hasFinish bool) {
			answer, err := env.server.ServeChallengeReceipt(t.Context(), ChallengeReceiptRequest{InferenceID: inference})
			require.NoError(t, err)
			txs, err := DevshardTxsFromBytes(answer.Mempool)
			require.NoError(t, err)
			for _, tx := range txs {
				hasFinish = hasFinish || tx.GetFinishInference() != nil
			}
			return answer.VideoRequest, hasFinish
		}

		videoRequest, hasFinish := ask()
		require.JSONEq(t, string(prompt), string(videoRequest))
		require.False(t, hasFinish)

		finalize := &types.DevshardTx{Tx: &types.DevshardTx_FinalizeRound{FinalizeRound: &types.MsgFinalizeRound{}}}
		_, err = env.server.host.HandleRequest(t.Context(), host.HostRequest{Diffs: []types.Diff{testutil.SignDiff(t, env.userSigner, "escrow-1", 2, []*types.DevshardTx{finalize})}})
		require.NoError(t, err)
		videoRequest, hasFinish = ask()
		require.Empty(t, videoRequest)
		require.True(t, hasFinish)
	})
}
