package validation

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func executorPayload(t *testing.T, stream []byte) []byte {
	t.Helper()
	payload, err := json.Marshal(map[string][]string{"events": strings.Split(strings.TrimSpace(string(stream)), "\n\n")})
	require.NoError(t, err)
	return payload
}

// Test flow:
// 1. The executor's stored stream has 10 tokens, then a final "abort" or "tool_calls" chunk with an empty logprobs list.
// 2. The validator replays the same tokens and ends with the engine's own "stop".
// 3. Assert the answer passes when the logprobs agree and fails when they disagree.
// 4. Assert an empty list ending in "stop", and an abort with no tokens at all, stay invalid.
func TestExecuteValidation_ExecutorAbortedAnswer(t *testing.T) {
	stored := replayPositions(grammarPrefix(10, -0.1), 0)
	for _, tc := range []struct {
		name       string
		stored     []replayPosition
		finalChunk string
		replayed   float64
		wantValid  bool
		wantReason string
	}{
		{name: "abort after tokens", stored: stored, finalChunk: abortedFinalChunk, replayed: -0.1, wantValid: true},
		{name: "abort after a streamed tool call", stored: stored, finalChunk: toolAbortChunk, replayed: -0.1, wantValid: true},
		{name: "abort over tokens the replay disagrees with", stored: stored, finalChunk: abortedFinalChunk, replayed: -6},
		{name: "empty list ending in stop", stored: stored, finalChunk: stoppedEmptyList, replayed: -0.1, wantReason: "Failed to get enforced tokens."},
		{name: "abort with no tokens", finalChunk: abortedFinalChunk, replayed: -0.1, wantReason: "Failed to get enforced tokens."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replay := replaySSE(replayPositions(grammarPrefix(10, tc.replayed), 0), true, true, finishChunk("stop"))
			result, err := ExecuteValidation(
				context.Background(), "715",
				minimalPrompt,
				executorPayload(t, replaySSE(tc.stored, true, true, tc.finalChunk)),
				staticExecutor(http.StatusOK, replay),
				10, uint64(len(tc.stored)), "processed_logprobs", 0,
			)
			require.NoError(t, err)
			require.NotNil(t, result)
			assert.Equal(t, tc.wantValid, result.IsSuccessful(), "got %#v", result)
			if tc.wantReason != "" {
				invalid, ok := result.(*InvalidInferenceResult)
				require.True(t, ok, "got %T", result)
				assert.Equal(t, tc.wantReason, invalid.Reason)
			}
		})
	}
}

// Test flow:
// 1. The executor's stored stream has 10 tokens and an "abort" ending, and the request asks for at least 11.
// 2. The validator's replay agrees with every token.
// 3. Assert the answer is invalid, so "abort" does not excuse an output below min_tokens.
func TestExecuteValidation_ExecutorAbortedAnswerBelowMinTokensIsInvalid(t *testing.T) {
	stored := replayPositions(grammarPrefix(10, -0.1), 0)
	result, err := ExecuteValidation(
		context.Background(), "715",
		[]byte(`{"messages":[],"min_tokens":11}`),
		executorPayload(t, replaySSE(stored, true, true, abortedFinalChunk)),
		staticExecutor(http.StatusOK, replaySSE(stored, true, true, finishChunk("stop"))),
		10, 10, "processed_logprobs", 0,
	)
	require.NoError(t, err)
	invalid, ok := result.(*InvalidInferenceResult)
	require.True(t, ok, "got %T", result)
	assert.Equal(t, "Output shorter than the requested min_tokens.", invalid.Reason)
}
