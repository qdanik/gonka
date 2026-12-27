package completionapi

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Test flow:
// 1. Parse a streamed answer ending in "abort", a JSON answer with two choices and an answer whose choice has no reason.
// 2. Assert FinishReasons returns every reason in order, and nothing when no choice carries one.
func TestFinishReasons(t *testing.T) {
	const token = `data: {"choices":[{"index":0,"delta":{"content":"x"},"logprobs":{"content":[{"token":"42","logprob":-0.5}]},"finish_reason":null}]}`

	streamed, err := NewCompletionResponseFromLinesFromResponsePayload(envelope(t, token, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"abort"}]}`, `data: [DONE]`))
	require.NoError(t, err)
	assert.Equal(t, []string{"abort"}, FinishReasons(streamed))

	plain, err := NewCompletionResponseFromBytes([]byte(`{"choices":[{"index":0,"finish_reason":"stop"},{"index":1,"finish_reason":"length"}]}`))
	require.NoError(t, err)
	assert.Equal(t, []string{"stop", "length"}, FinishReasons(plain))

	noReason, err := NewCompletionResponseFromLinesFromResponsePayload(envelope(t, token, `data: [DONE]`))
	require.NoError(t, err)
	assert.Empty(t, FinishReasons(noReason))
}

// Test flow:
// 1. Parse streamed and JSON answers that differ in finish_reason and in whether they carry a scored token.
// 2. Assert an "abort" reason, or choices with neither a reason nor a token, count as aborted.
// 3. Assert a tokenless "stop", tokens without a reason, a stream with no choices and a stream with an error event do not.
func TestIsAborted(t *testing.T) {
	const (
		role      = `data: {"choices":[{"index":0,"delta":{"role":"assistant"},"logprobs":null,"finish_reason":null}]}`
		token     = `data: {"choices":[{"index":0,"delta":{"content":"x"},"logprobs":{"content":[{"token":"42","logprob":-0.5}]},"finish_reason":null}]}`
		abort     = `data: {"choices":[{"index":0,"delta":{},"logprobs":{"content":[]},"finish_reason":"abort"}]}`
		stop      = `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`
		usage     = `data: {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":0}}`
		done      = `data: [DONE]`
		toolAbort = `data: {"choices":[{"index":0,"delta":{},"logprobs":{"content":[]},"finish_reason":"tool_calls"}]}`
		toolStop  = `data: {"choices":[{"index":0,"delta":{},"logprobs":{"content":[{"token":"43","logprob":-0.5}]},"finish_reason":"tool_calls"}]}`
	)
	for _, tc := range []struct {
		name    string
		payload []byte
		want    bool
	}{
		{"streamed abort with tokens", envelope(t, token, abort, done), true},
		{"json abort with tokens", []byte(`{"choices":[{"index":0,"finish_reason":"abort","logprobs":{"content":[{"token":"42","logprob":-0.5}]}}]}`), true},
		{"streamed abort before the first token", envelope(t, role, abort, usage, done), true},
		{"streamed neither reason nor token", envelope(t, role, usage, done), true},
		{"json neither reason nor token", []byte(`{"choices":[{"index":0,"message":{"role":"assistant"},"logprobs":null}]}`), true},
		{"streamed abort after a tool call", envelope(t, token, toolAbort, done), true},
		{"tool calls with the last token", envelope(t, token, toolStop, done), false},
		{"tool calls without a probability list", envelope(t, token, `data: {"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`, done), false},
		{"string error after the role chunk", envelope(t, role, `data: {"error":"boom"}`, done), false},
		{"stop without tokens", envelope(t, role, stop, usage, done), false},
		{"tokens without reason", envelope(t, token, done), false},
		{"error only stream", envelope(t, `data: {"error":{"message":"boom"}}`, done), false},
		{"error after the role chunk", envelope(t, role, `data: {"error":{"message":"boom"}}`, done), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response, err := NewCompletionResponseFromLinesFromResponsePayload(tc.payload)
			require.NoError(t, err)
			assert.Equal(t, tc.want, IsAborted(response))
		})
	}
}
