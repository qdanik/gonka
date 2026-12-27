package timeoutclaim

import (
	"crypto/sha256"
	"testing"

	"google.golang.org/protobuf/proto"

	"devshard/types"
)

// Test flow:
//  1. Build a Finish whose response hash, served hash or neither is the payload's, and transactions that are no Finish at all.
//  2. Call `Commits` with each and the payload.
//  3. Assert it holds exactly when one of the two hashes is the payload's.
func TestCommitsHoldsForEitherHashOfThePayload(t *testing.T) {
	payload := []byte(`{"events":["data: {}"]}`)
	own, other := sha256.Sum256(payload), sha256.Sum256([]byte("other"))
	finish := func(responseHash, servedHash []byte) *types.DevshardTx {
		return &types.DevshardTx{Tx: &types.DevshardTx_FinishInference{FinishInference: &types.MsgFinishInference{ResponseHash: responseHash, ServedHash: servedHash}}}
	}
	cases := []struct {
		name string
		tx   *types.DevshardTx
		want bool
	}{
		{name: "the response hash", tx: finish(own[:], nil), want: true},
		{name: "the served hash", tx: finish(other[:], own[:]), want: true},
		{name: "neither hash", tx: finish(other[:], other[:]), want: false},
		{name: "another transaction", tx: &types.DevshardTx{Tx: &types.DevshardTx_ConfirmStart{ConfirmStart: &types.MsgConfirmStart{InferenceId: 1}}}, want: false},
		{name: "no transaction", tx: &types.DevshardTx{}, want: false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			finishTx, err := proto.Marshal(testCase.tx)
			if err != nil {
				t.Fatalf("Marshal() = %v, want nil", err)
			}
			if got := Commits(finishTx, payload); got != testCase.want {
				t.Errorf("Commits(%s) = %v, want %v", testCase.name, got, testCase.want)
			}
		})
	}
}
