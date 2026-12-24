package host

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"devshard"
	"devshard/storage"
	"devshard/types"
)

const (
	checkRandomnessTag = "devshard/video-check/v1"

	signatureLength  = 65
	signatureRLength = 32
)

// errFinishFound ends ReadDiffPages at the diff with the finish.
var errFinishFound = errors.New("finish found")

// DeriveCheckRandomness returns the value that picks the step of a video a check looks at. Each host derives it from its own diffs up to latestNonce: a hash of the escrow, the inference and R, the first half of the owner's signature on the diff that carries the finish. The executor signs the finish before R exists. The error wraps ErrValidationNotComparable when no later try would help.
func DeriveCheckRandomness(store storage.DiffReader, escrowID string, inferenceID, latestNonce uint64) ([]byte, error) {
	finish, err := findFinish(store, escrowID, inferenceID, latestNonce)
	if err != nil {
		return nil, err
	}
	signature := finish.UserSig
	if len(signature) != signatureLength {
		return nil, fmt.Errorf("%w: the diff with the finish of inference %d has a signature of %d bytes", devshard.ErrValidationNotComparable, inferenceID, len(signature))
	}

	var hashed []byte
	for _, text := range []string{checkRandomnessTag, escrowID} {
		hashed = binary.BigEndian.AppendUint32(hashed, uint32(len(text)))
		hashed = append(hashed, text...)
	}
	hashed = binary.BigEndian.AppendUint64(hashed, inferenceID)
	// The other half is left out: anyone can change it and keep the signature valid.
	hashed = append(hashed, signature[:signatureRLength]...)
	randomness := sha256.Sum256(hashed)
	return randomness[:], nil
}

// FinishStoredAt returns when this host stored the diff with the finish of an inference. It is this host's own clock, so it may decide a vote and never a state.
func FinishStoredAt(store storage.DiffReader, escrowID string, inferenceID, latestNonce uint64) (time.Time, error) {
	finish, err := findFinish(store, escrowID, inferenceID, latestNonce)
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(finish.CreatedAt, 0), nil
}

func findFinish(store storage.DiffReader, escrowID string, inferenceID, latestNonce uint64) (finish types.DiffRecord, err error) {
	err = storage.ReadDiffPages(store, escrowID, inferenceID, latestNonce, func(page []types.DiffRecord) error {
		for _, diff := range page {
			if carriesFinish(diff, inferenceID) {
				finish = diff
				return errFinishFound
			}
		}
		return nil
	})
	if err == nil {
		return finish, fmt.Errorf("%w: no diff up to nonce %d carries the finish of inference %d", devshard.ErrValidationNotComparable, latestNonce, inferenceID)
	}
	if !errors.Is(err, errFinishFound) {
		return finish, fmt.Errorf("find the finish of inference %d: %w", inferenceID, err)
	}
	return finish, nil
}

func carriesFinish(diff types.DiffRecord, inferenceID uint64) bool {
	for _, tx := range diff.Txs {
		if finish := tx.GetFinishInference(); finish != nil && finish.InferenceId == inferenceID {
			return true
		}
	}
	return false
}
