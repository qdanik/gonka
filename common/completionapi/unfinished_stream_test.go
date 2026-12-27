package completionapi

import (
	"encoding/json"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func envelope(t *testing.T, lines ...string) []byte {
	t.Helper()
	payload, err := json.Marshal(SerializedStreamedResponse{Events: lines})
	require.NoError(t, err)
	return payload
}

// Test flow:
//  1. Wrap each case's data lines into an events envelope.
//  2. Assert the rule calls it unfinished exactly when the case says so.
func TestIsUnfinishedStreamByShape(t *testing.T) {
	const content = `data: {"choices":[{"index":0,"delta":{"content":"Hi"},"finish_reason":null}]}`
	const done = `data: [DONE]`
	ended := func(reason string) string {
		return `data: {"choices":[{"index":0,"delta":{},"finish_reason":` + reason + `}]}`
	}
	cases := []struct {
		name       string
		lines      []string
		unfinished bool
	}{
		{"content then close", []string{content}, true},
		{"role only", []string{`data: {"choices":[{"index":0,"delta":{"role":"assistant"}}]}`}, true},
		{"tool call deltas then close", []string{`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{"}}]},"finish_reason":null}]}`}, true},
		{"per chunk usage then close", []string{`data: {"choices":[{"index":0,"delta":{"content":"Hi"}}],"usage":{"completion_tokens":1}}`}, true},
		{"empty finish reason", []string{content, ended(`""`)}, true},
		{"null usage and error", []string{`data: {"choices":[{"delta":{"content":"Hi"}}],"usage":null,"error":null}`}, true},
		{"normal end", []string{content, ended(`"stop"`), done}, false},
		{"stop with stop_reason", []string{content, `data: {"choices":[{"delta":{},"finish_reason":"stop","stop_reason":"###"}]}`, done}, false},
		{"stop_reason token id alone", []string{content, `data: {"choices":[{"delta":{},"stop_reason":151645}]}`}, false},
		{"length", []string{content, ended(`"length"`), done}, false},
		{"tool_calls", []string{content, ended(`"tool_calls"`), done}, false},
		{"content_filter", []string{content, ended(`"content_filter"`), done}, false},
		{"abort", []string{content, ended(`"abort"`), done}, false},
		{"finish reason without done", []string{content, ended(`"stop"`)}, false},
		{"done without finish reason", []string{content, done}, false},
		{"usage tail without done", []string{content, `data: {"choices":[],"usage":{"completion_tokens":1}}`}, false},
		{"error event after content", []string{content, `data: {"error":{"message":"boom"}}`}, false},
		{"error event alone", []string{`data: {"error":{"message":"boom"}}`}, false},
		{"string error", []string{content, `data: {"error":"boom"}`}, false},
		{"error object", []string{content, `data: {"object":"error","message":"boom"}`}, false},
		{"malformed json", []string{content, `data: {"choices":[`}, false},
		{"plain json relayed as sse", []string{`data: {"choices":[{"message":{"content":"Hi"},"finish_reason":"stop"}]}`, done}, false},
		{"null choice", []string{`data: {"choices":[null]}`}, true},
		{"choices that is not an array", []string{content, `data: {"choices":{"index":0}}`}, false},
		{"choice that is not an object", []string{content, `data: {"choices":[0]}`}, false},
		{"no choices at all", []string{`data: {"id":"x"}`}, false},
		{"nothing", []string{""}, false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			require.Equal(t, testCase.unfinished, IsUnfinishedStream(envelope(t, testCase.lines...)))
		})
	}
}

// Test flow:
//  1. Pass an empty body, a plain completion and a completion with an `events` field beside its choices.
//  2. Assert none is called unfinished.
func TestIsUnfinishedStreamSparesWhatIsNotAnEnvelope(t *testing.T) {
	for _, payload := range []string{
		``,
		`{"choices":[{"message":{"content":"Hi"}}]}`,
		`{"events":["data: {\"choices\":[{\"delta\":{}}]}"],"choices":[{"message":{"content":"Hi"}}]}`,
	} {
		require.False(t, IsUnfinishedStream([]byte(payload)), payload)
	}
}

// Test flow:
//  1. Build one event of a mebibyte whose choices array holds only tiny elements.
//  2. Assert judging it allocates a small multiple of its size, not one struct per element.
func TestIsUnfinishedStreamDoesNotMultiplyTheBodyInMemory(t *testing.T) {
	for _, element := range []string{"0", "{}"} {
		t.Run(element, func(t *testing.T) {
			elements := strings.Repeat(element+",", (1<<20)/(len(element)+1)) + element
			payload := envelope(t, `data: {"choices":[`+elements+`]}`)

			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			IsUnfinishedStream(payload)
			runtime.ReadMemStats(&after)

			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(60*len(payload)))
		})
	}
}

// Test flow:
//  1. Read a recorded stream and find its first chunk with choices and the line that ends it.
//  2. For every prefix, build the stored envelope and its served view.
//  3. Assert both are unfinished from the first choices chunk until the ending line, and finished otherwise.
func TestIsUnfinishedStreamOverEveryPrefixOfARecordedStream(t *testing.T) {
	lines := readLines(t, "test_data/response_streamed.txt")
	firstChoices, ending := -1, -1
	for i, line := range lines {
		if firstChoices < 0 && strings.Contains(line, `"choices":[{`) {
			firstChoices = i
		}
		if ending < 0 && strings.Contains(line, `"finish_reason":"`) {
			ending = i
		}
	}
	require.True(t, firstChoices >= 0 && ending > firstChoices, "fixture has choices before its ending")

	for n := 1; n <= len(lines); n++ {
		stored := envelope(t, lines[:n]...)
		served, err := StripForGateway(stored)
		require.NoError(t, err)
		want := n > firstChoices && n <= ending
		require.Equal(t, want, IsUnfinishedStream(stored), "stored prefix of %d lines", n)
		require.Equal(t, want, IsUnfinishedStream(served), "served prefix of %d lines", n)
	}
}
