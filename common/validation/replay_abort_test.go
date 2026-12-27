package validation

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	roleOnlyChunk     = `{"id":"replay","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant"},"logprobs":null,"finish_reason":null}],"usage":null}`
	abortedFinalChunk = `{"id":"replay","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"logprobs":{"content":[]},"finish_reason":"abort"}],"usage":null}`
	toolAbortChunk    = `{"id":"replay","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"logprobs":{"content":[]},"finish_reason":"tool_calls"}],"usage":null}`
	stoppedEmptyList  = `{"id":"replay","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"logprobs":{"content":[]},"finish_reason":"stop"}],"usage":null}`
)

func finishChunk(finishReason string) string {
	return `{"id":"replay","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"logprobs":null,"finish_reason":"` + finishReason + `"}],"usage":null}`
}

// Test flow:
// 1. The executor claims 100 output tokens and the validator's complete replay stream has 2.
// 2. Ended with "abort" (vLLM dropped the request at PoC start): ErrReplayAborted, no result.
// 3. Ended with "tool_calls" and an empty logprobs list (an abort after a streamed tool call): the same.
// 4. Ended with "stop", "length", "tool_calls" or no reason at all: still "Inflated token counts.".
func TestExecuteValidation_AbortedShortReplayIsDeferred(t *testing.T) {
	positions := replayPositions([]float64{-0.5, -0.5}, 0)
	for _, tc := range []struct {
		name         string
		finalChunk   string
		wantDeferred bool
	}{
		{name: "abort", finalChunk: finishChunk("abort"), wantDeferred: true},
		{name: "abort after a tool call", finalChunk: toolAbortChunk, wantDeferred: true},
		{name: "tool calls", finalChunk: finishChunk("tool_calls")},
		{name: "stop", finalChunk: finishChunk("stop")},
		{name: "length", finalChunk: finishChunk("length")},
		{name: "tokens without reason"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replay := replaySSE(positions, true, true, tc.finalChunk)
			result, err := ExecuteValidation(
				context.Background(), "710",
				minimalPrompt,
				responsePayloadJSON("42", -0.5),
				staticExecutor(http.StatusOK, replay),
				10, 100, "processed_logprobs", 0,
			)
			if tc.wantDeferred {
				require.ErrorIs(t, err, ErrReplayAborted)
				assert.Contains(t, err.Error(), "inference 710")
				assert.Nil(t, result)
				return
			}
			require.NoError(t, err)
			invalid, ok := result.(*InvalidInferenceResult)
			require.True(t, ok, "got %T", result)
			assert.Equal(t, "Inflated token counts.", invalid.Reason)
		})
	}
}

// Test flow:
// 1. The replay is a role chunk, a usage chunk with no choices and zero completion tokens, and [DONE].
// 2. Check it against a normal stored answer and against the empty sentinel.
// 3. Assert both return ErrReplayAborted and no result.
func TestExecuteValidation_TokenlessReplayWithoutFinishReasonIsDeferred(t *testing.T) {
	replay := replaySSE(nil, true, true, roleOnlyChunk)
	for name, stored := range map[string]string{"stored answer": "42", "empty sentinel": "<EMPTY>"} {
		t.Run(name, func(t *testing.T) {
			result, err := ExecuteValidation(
				context.Background(), "713",
				minimalPrompt,
				responsePayloadJSON(stored, -0.5),
				staticExecutor(http.StatusOK, replay),
				10, 100, "processed_logprobs", 0,
			)
			require.ErrorIs(t, err, ErrReplayAborted)
			assert.Nil(t, result)
		})
	}
}

// Test flow:
// 1. The replay has no tokens but the node finished it with "stop" or "length".
// 2. Assert it is scored: the executor's 100 claimed output tokens are inflated.
func TestExecuteValidation_TokenlessFinishedReplayIsScored(t *testing.T) {
	for _, finishReason := range []string{"stop", "length"} {
		t.Run(finishReason, func(t *testing.T) {
			result, err := ExecuteValidation(
				context.Background(), "714",
				minimalPrompt,
				responsePayloadJSON("42", -0.5),
				staticExecutor(http.StatusOK, replaySSE(nil, true, true, finishChunk(finishReason))),
				10, 100, "processed_logprobs", 0,
			)
			require.NoError(t, err)
			invalid, ok := result.(*InvalidInferenceResult)
			require.True(t, ok, "got %T", result)
			assert.Equal(t, "Inflated token counts.", invalid.Reason)
		})
	}
}

// Test flow:
// 1. The executor stored the empty sentinel, so the replay runs without enforced tokens.
// 2. A replay aborted before its first token is deferred, not "prompt is servable".
// 3. A replay that the node finished ("stop") keeps that invalid verdict.
func TestExecuteValidation_AbortedEmptySentinelReplayIsDeferred(t *testing.T) {
	aborted := replaySSE(nil, true, true, finishChunk("abort"))
	result, err := ExecuteValidation(
		context.Background(), "711",
		minimalPrompt,
		responsePayloadJSON("<EMPTY>", -0.5),
		staticExecutor(http.StatusOK, aborted),
		0, 0, "processed_logprobs", 0,
	)
	require.ErrorIs(t, err, ErrReplayAborted)
	assert.Nil(t, result)

	served := replaySSE(replayPositions([]float64{-0.5}, 0), true, true, finishChunk("stop"))
	result, err = ExecuteValidation(
		context.Background(), "711",
		minimalPrompt,
		responsePayloadJSON("<EMPTY>", -0.5),
		staticExecutor(http.StatusOK, served),
		0, 0, "processed_logprobs", 0,
	)
	require.NoError(t, err)
	invalid, ok := result.(*InvalidInferenceResult)
	require.True(t, ok, "got %T", result)
	assert.Equal(t, "Executor returned error but prompt is servable.", invalid.Reason)
}

// Test flow:
// 1. The validator's node answers with a non-streamed body whose choice ended with "abort".
// 2. Assert ErrReplayAborted and no result.
func TestExecuteValidation_AbortedNonStreamReplayIsDeferred(t *testing.T) {
	replay := []byte(`{"id":"replay","object":"chat.completion","choices":[{"index":0,"finish_reason":"abort",` +
		`"logprobs":{"content":[{"token":"42","logprob":-0.5,"top_logprobs":[{"token":"42","logprob":-0.5}]}]}}],` +
		`"usage":{"prompt_tokens":10,"completion_tokens":1,"total_tokens":11}}`)
	result, err := ExecuteValidation(
		context.Background(), "712",
		minimalPrompt,
		responsePayloadJSON("42", -0.5),
		staticExecutor(http.StatusOK, replay),
		10, 100, "processed_logprobs", 0,
	)
	require.ErrorIs(t, err, ErrReplayAborted)
	assert.Nil(t, result)
}
