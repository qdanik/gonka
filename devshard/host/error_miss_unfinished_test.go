package host

import (
	"testing"

	"github.com/stretchr/testify/require"

	"devshard/internal/testutil"
	"devshard/types"
)

// Test flow:
//  1. Sign a Finish over each case's hashes.
//  2. Verify the miss with the case's payload.
//  3. Assert a cut is accepted under either hash, and a complete answer, a trimmed one and another escrow's are rejected with their cause.
func TestVerifyErrorMissOnASignedStream(t *testing.T) {
	const (
		content = `data: {"choices":[{"index":0,"delta":{"content":"Hi"},"finish_reason":null}]}`
		ended   = `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`
		done    = `data: [DONE]`
	)
	environment := newErrorTimeoutEnv(t)
	cut := streamedPayload(t, []string{content})
	whole := streamedPayload(t, []string{content, ended, done})
	trimmed := streamedPayload(t, []string{content})
	otherHash := payloadSHA256([]byte("other view"))

	cases := []struct {
		name         string
		responseHash []byte
		servedHash   []byte
		escrowID     string
		payload      []byte
		cause        string
	}{
		{"cut under the response hash", payloadSHA256(cut), otherHash, "escrow-1", cut, ""},
		{"cut under the served hash", otherHash, payloadSHA256(cut), "escrow-1", cut, ""},
		{"complete answer", payloadSHA256(whole), otherHash, "escrow-1", whole, ErrorTimeoutRejectNotErrorBody},
		{"complete answer trimmed by the claimant", payloadSHA256(whole), otherHash, "escrow-1", trimmed, ErrorTimeoutRejectHashMismatch},
		{"another escrow", payloadSHA256(cut), otherHash, "escrow-2", cut, ErrorTimeoutRejectNoFinishTx},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			finish := &types.MsgFinishInference{
				InferenceId: 1, ResponseHash: testCase.responseHash, ServedHash: testCase.servedHash,
				ExecutorSlot: 1, EscrowId: testCase.escrowID,
			}
			finish.ProposerSig = testutil.SignProposerTx(t, environment.hosts[1], finish)

			accept, votedHash, cause, err := VerifyErrorMiss(environment.st, 1, marshalFinishTx(t, finish), testCase.payload, nil, environment.sm)
			require.NoError(t, err)
			require.Equal(t, testCase.cause == "", accept, "reject cause: %s", cause)
			require.Equal(t, testCase.cause, cause)
			if accept {
				require.Equal(t, testCase.responseHash, votedHash)
			}
		})
	}
}
