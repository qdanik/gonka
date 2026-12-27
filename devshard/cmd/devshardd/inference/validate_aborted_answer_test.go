//go:build devshard_test

package inference

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	devshardpkg "devshard"
)

const abortedChunk = `data: {"choices":[{"index":0,"delta":{},"logprobs":{"content":[]},"finish_reason":"abort"}]}`

// Test flow:
// 1. The executor stored two scored tokens, then a final "abort" chunk with an empty logprobs list.
// 2. The validator replays the same tokens and ends with "stop".
// 3. Assert the vote is Valid:true.
func TestValidator_Validate_ExecutorAbortedAnswerVotesValid(t *testing.T) {
	const usage = `data: {"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":2}}`
	stored, err := json.Marshal(map[string][]string{"events": {scoredChunk, scoredChunk, abortedChunk, usage, doneLine}})
	require.NoError(t, err)
	fetch := func(context.Context, devshardpkg.ValidateRequest, string, uint64) ([]byte, []byte, error) {
		return []byte(`{"messages":[{"role":"user","content":"hi"}],"max_tokens":16}`), stored, nil
	}
	executeML := func(context.Context, string, string, []byte) (*http.Response, error) {
		body := sseBody(scoredChunk, scoredChunk, endedChunk("stop"), usage, doneLine)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	}
	req := faultReq(10)
	req.InputTokens = 12
	req.OutputTokens = 2

	result, err := newFaultTestValidator(10, true, fetch, executeML, nil).Validate(context.Background(), req)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.True(t, result.Valid, "reason: %s", result.Reason)
}
