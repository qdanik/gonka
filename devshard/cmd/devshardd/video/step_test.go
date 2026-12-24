package video

import (
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type zeroReader struct{}

func (zeroReader) Read(piece []byte) (int, error) { return len(piece), nil }

type nodeAnswer func(*http.Request) (*http.Response, error)

func (answer nodeAnswer) RoundTrip(request *http.Request) (*http.Response, error) {
	return answer(request)
}

// Test flow:
//  1. Open a video whose ML node sends the longest message allowed, and one byte more.
//  2. Assert the first passes in pieces of at most 1 MiB, and the second ends in an error, so the plugin of the checking node never judges it.
func TestAStepHasALargestSize(t *testing.T) {
	for name, message := range map[string]struct {
		size    int64
		wantErr error
	}{
		"at the limit":   {maxStepSize, nil},
		"over the limit": {maxStepSize + 1, errStepTooLarge},
	} {
		t.Run(name, func(t *testing.T) {
			library, err := NewLibrary(t.TempDir(), 1, time.Hour)
			require.NoError(t, err)
			leaveJob(t, library, committedCat(), time.Now())
			runner := NewRunner(library, &http.Client{Transport: nodeAnswer(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(io.LimitReader(zeroReader{}, message.size))}, nil
			})})

			longest := 0
			err = runner.OpenStep(t.Context(), testEscrow, 7, []byte{1}, nil, func(piece []byte) error {
				longest = max(longest, len(piece))
				return nil
			})

			require.ErrorIs(t, err, message.wantErr)
			require.LessOrEqual(t, longest, maxStepPiece)
		})
	}
}
