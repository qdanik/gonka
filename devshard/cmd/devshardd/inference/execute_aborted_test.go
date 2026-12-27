//go:build devshard_test

package inference

import (
	"testing"

	inferenceTypes "github.com/productscience/inference/x/inference/types"
	"github.com/stretchr/testify/require"
)

const (
	roleChunk           = `data: {"choices":[{"index":0,"delta":{"role":"assistant"},"logprobs":null,"finish_reason":null}]}`
	noOutputUsage       = `data: {"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":0}}`
	atLeastTwoStreamed  = `{"model":"m","stream":true,"min_tokens":2,"messages":[{"role":"user","content":"hi"}]}`
	plainPrompt         = `{"model":"m","messages":[{"role":"user","content":"hi"}]}`
	atLeastTwoPlain     = `{"model":"m","min_tokens":2,"messages":[{"role":"user","content":"hi"}]}`
	abortedNoTokensJSON = `{"choices":[{"index":0,"message":{"role":"assistant","content":""},"logprobs":{"content":[]},"finish_reason":"abort"}],"usage":{"prompt_tokens":7,"completion_tokens":0}}`
	abortedOneTokenJSON = `{"choices":[{"index":0,"message":{"role":"assistant","content":"Hi"},"logprobs":{"content":[{"token":"13","logprob":-0.25,"top_logprobs":[{"token":"13","logprob":-0.25}]}]},"finish_reason":"abort"}],"usage":{"prompt_tokens":7,"completion_tokens":1}}`
)

// Test flow:
// 1. Execute against aborted answers without tokens, streamed or plain JSON, with and without a caller.
// 2. Cover answers with and without a finish reason.
// 3. Assert each run fails with errAbortedResponse, nothing is stored and the chain is not asked for its phase.
func TestExecuteInferenceRefusesAnAbortedAnswerWithoutTokens(t *testing.T) {
	cases := []struct {
		name        string
		prompt      string
		contentType string
		body        string
	}{
		{"streamed abort without tokens", unfinishedPrompt, "text/event-stream", sseBody(roleChunk, abortedChunk, noOutputUsage, doneLine)},
		{"streamed neither reason nor tokens", unfinishedPrompt, "text/event-stream", sseBody(roleChunk, noOutputUsage, doneLine)},
		{"json abort without tokens", plainPrompt, "application/json", abortedNoTokensJSON},
	}
	for _, testCase := range cases {
		for mode, writer := range writers() {
			t.Run(testCase.name+"/"+mode, func(t *testing.T) {
				store := &recordingPayloadStore{}
				chain := chainAt(1010)
				engine := &Engine{epochInfo: chain}

				result, err := executePrompt(store, testCase.prompt, testCase.contentType, testCase.body, writer(), engine.mayBeCutByPoC)

				require.ErrorIs(t, err, errAbortedResponse)
				require.Nil(t, result)
				require.Nil(t, store.responsePayload, "a refused answer must not be stored")
				require.Zero(t, chain.calls)
			})
		}
	}
}

// Test flow:
// 1. Execute a stream that ended with "abort" after scored tokens, in the PoC validation and confirmation validation phases.
// 2. Assert it is signed and stored, and the chain is never asked for its phase.
func TestExecuteInferenceSignsAnAbortedStreamWithScoredTokensInEveryPhase(t *testing.T) {
	phases := map[string]*fakeEpochInfo{
		"poc validation":          chainAt(1150),
		"confirmation validation": confirmationAt(inferenceTypes.ConfirmationPoCPhase_CONFIRMATION_POC_VALIDATION),
	}
	for name, chain := range phases {
		t.Run(name, func(t *testing.T) {
			store := &recordingPayloadStore{}
			engine := &Engine{epochInfo: chain}

			result, err := executeUpstream(store, "text/event-stream", sseBody(scoredChunk, abortedChunk, doneLine), nil, engine.mayBeCutByPoC)

			require.NoError(t, err)
			require.NotEmpty(t, result.ResponseHash)
			require.NotNil(t, store.responsePayload)
			require.Zero(t, chain.calls)
		})
	}
}

// Test flow:
// 1. Execute aborted answers with tokens at and below the client's min_tokens, streamed and plain JSON, and a tokenless answer that ended with "stop".
// 2. Assert each is signed and stored.
func TestExecuteInferenceSignsWhatTheAbortCheckMustNotRefuse(t *testing.T) {
	cases := []struct {
		name        string
		prompt      string
		contentType string
		body        string
	}{
		{"streamed abort at min_tokens", atLeastTwoStreamed, "text/event-stream", sseBody(scoredChunk, scoredChunk, abortedChunk, doneLine)},
		{"streamed abort below min_tokens", atLeastTwoStreamed, "text/event-stream", sseBody(scoredChunk, abortedChunk, doneLine)},
		{"json abort below min_tokens", atLeastTwoPlain, "application/json", abortedOneTokenJSON},
		{"json abort with tokens", plainPrompt, "application/json", abortedOneTokenJSON},
		{"streamed stop without tokens", unfinishedPrompt, "text/event-stream", sseBody(roleChunk, endedChunk("stop"), noOutputUsage, doneLine)},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			store := &recordingPayloadStore{}

			result, err := executePrompt(store, testCase.prompt, testCase.contentType, testCase.body, nil, notGeneratingPoC)

			require.NoError(t, err)
			require.NotEmpty(t, result.ResponseHash)
			require.NotNil(t, store.responsePayload)
		})
	}
}
