package timeoutclaim

import (
	"bytes"
	"crypto/sha256"

	"devshard/types"
)

// Commits reports whether finishTx is a Finish over payload: its response hash or its served hash is the payload's.
func Commits(finishTx, payload []byte) bool {
	tx := &types.DevshardTx{}
	if err := types.UnmarshalHostTx(finishTx, tx); err != nil {
		return false
	}
	finish := tx.GetFinishInference()
	if finish == nil {
		return false
	}
	sum := sha256.Sum256(payload)
	return bytes.Equal(sum[:], finish.ResponseHash) || bytes.Equal(sum[:], finish.ServedHash)
}
