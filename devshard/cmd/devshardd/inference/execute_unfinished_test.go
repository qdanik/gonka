package inference

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"common/completionapi"
	devshardpkg "devshard"
)

const (
	contentChunk = `data: {"choices":[{"index":0,"delta":{"content":"Hi"},"finish_reason":null}]}`
	doneLine     = `data: [DONE]`
)

func endedChunk(reason string) string {
	return `data: {"choices":[{"index":0,"delta":{},"finish_reason":"` + reason + `"}]}`
}

func executeUpstream(store PayloadStore, contentType, body string, writer http.ResponseWriter) (*devshardpkg.ExecuteResult, error) {
	return executeInference(context.Background(),
		devshardpkg.ExecuteRequest{
			InferenceID: 1, EscrowID: "60453", Model: "m",
			Prompt:         []byte(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`),
			ResponseWriter: writer,
		},
		store, 1,
		func(context.Context, string, []byte) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{contentType}}, Body: io.NopCloser(strings.NewReader(body))}, nil
		},
		fixedChainParams{}, true, fixedVocabularySize(0))
}

func sseBody(lines ...string) string { return strings.Join(lines, "\n\n") + "\n\n" }

func writers() map[string]func() http.ResponseWriter {
	return map[string]func() http.ResponseWriter{
		"relayed":   func() http.ResponseWriter { return httptest.NewRecorder() },
		"no caller": func() http.ResponseWriter { return nil },
	}
}

// Test flow:
//  1. Execute against an upstream whose event stream closes with no ending, with and without a caller.
//  2. Assert the run fails as unfinished and nothing is stored.
func TestExecuteInferenceRefusesAStreamThatClosedWithoutAnEnding(t *testing.T) {
	shapes := map[string][]string{
		"content":          {contentChunk},
		"role only":        {`data: {"choices":[{"index":0,"delta":{"role":"assistant"}}]}`},
		"tool call deltas": {`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{"}}]}}]}`},
		"per chunk usage":  {`data: {"choices":[{"index":0,"delta":{"content":"Hi"}}],"usage":{"prompt_tokens":7,"completion_tokens":1}}`},
	}
	for name, lines := range shapes {
		for mode, writer := range writers() {
			t.Run(name+"/"+mode, func(t *testing.T) {
				store := &recordingPayloadStore{}
				_, err := executeUpstream(store, "text/event-stream", sseBody(lines...), writer())
				require.ErrorIs(t, err, errUnfinishedResponse)
				require.Nil(t, store.responsePayload, "a refused stream must not be stored")
			})
		}
	}
}

// Test flow:
//  1. Execute against each way an answer ends, streamed or plain JSON, with and without a caller.
//  2. Assert every run returns a result to sign.
func TestExecuteInferenceSignsEveryAnswerThatEnded(t *testing.T) {
	const usage = `data: {"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":1}}`
	shapes := map[string][]string{
		"stop":                       {contentChunk, endedChunk("stop"), usage, doneLine},
		"stop sequence":              {contentChunk, `data: {"choices":[{"delta":{},"finish_reason":"stop","stop_reason":"###"}]}`, doneLine},
		"length":                     {contentChunk, endedChunk("length"), doneLine},
		"tool calls":                 {contentChunk, endedChunk("tool_calls"), doneLine},
		"content filter":             {contentChunk, endedChunk("content_filter"), doneLine},
		"abort":                      {contentChunk, endedChunk("abort"), doneLine},
		"finish reason without done": {contentChunk, endedChunk("stop")},
		"done without finish reason": {contentChunk, doneLine},
		"usage tail without done":    {contentChunk, usage},
		"error after content":        {contentChunk, `data: {"error":{"message":"boom"}}`},
		"error alone":                {`data: {"error":{"message":"boom"}}`, doneLine},
		"string error":               {contentChunk, `data: {"error":"boom"}`},
	}
	for name, lines := range shapes {
		for mode, writer := range writers() {
			t.Run(name+"/"+mode, func(t *testing.T) {
				result, err := executeUpstream(&recordingPayloadStore{}, "text/event-stream", sseBody(lines...), writer())
				require.NoError(t, err)
				require.NotEmpty(t, result.ResponseHash)
			})
		}
	}
	for mode, writer := range writers() {
		t.Run("plain json/"+mode, func(t *testing.T) {
			result, err := executeUpstream(&recordingPayloadStore{}, "application/json",
				`{"choices":[{"index":0,"message":{"content":"Hi"}}],"usage":{"prompt_tokens":7,"completion_tokens":1}}`, writer())
			require.NoError(t, err)
			require.NotEmpty(t, result.ResponseHash)
		})
	}
}

// Test flow:
//  1. Store a cut stream as an earlier run would have.
//  2. Recover it through stored-only recovery and through a run that lost the store race.
//  3. Assert both refuse it.
func TestACutStreamStoredEarlierIsNotSigned(t *testing.T) {
	cut, err := json.Marshal(completionapi.SerializedStreamedResponse{Events: []string{contentChunk}})
	require.NoError(t, err)
	prompt := []byte(recoverPrompt)

	t.Run("stored only recovery", func(t *testing.T) {
		store := &memoryPayloads{}
		canonical, err := devshardpkg.CanonicalizeJSON(prompt)
		require.NoError(t, err)
		require.NoError(t, store.Store(context.Background(), "e", 1, 5, canonical, cut))
		writer := httptest.NewRecorder()
		req := recoveryRequest(t, devshardpkg.RecoveryStoredOnly, 5)
		req.ResponseWriter = writer

		result, err := recoverStoredExecution(context.Background(), req, store, 5)
		require.ErrorIs(t, err, errUnfinishedResponse)
		require.Nil(t, result)
		require.Empty(t, writer.Body.String())
	})
	t.Run("lost the store race", func(t *testing.T) {
		store := &memoryPayloads{}
		require.NoError(t, store.Store(context.Background(), "60453", 1, 1, prompt, cut))

		result, err := executeUpstream(store, "text/event-stream", sseBody(contentChunk, endedChunk("stop"), doneLine), httptest.NewRecorder())
		require.ErrorIs(t, err, errUnfinishedResponse)
		require.Nil(t, result)
	})
}
