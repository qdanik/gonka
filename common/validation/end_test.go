package validation

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type endPos struct {
	token   string
	logprob float64
	offTop  bool
}

func endText() []endPos {
	return []endPos{{token: "11", logprob: -0.1}, {token: "12", logprob: -0.1}, {token: "13", logprob: -0.1}}
}

func textThen(more ...endPos) []endPos { return append(endText(), more...) }

func eosAt(logprob float64) endPos { return endPos{token: "2", logprob: logprob} }

func endChunkJSON(p endPos) string {
	top := []map[string]any{{"token": "500", "logprob": 0}}
	if !p.offTop {
		top = append(top, map[string]any{"token": p.token, "logprob": p.logprob})
	}
	chunk, _ := json.Marshal(map[string]any{
		"id":     "replay",
		"object": "chat.completion.chunk",
		"choices": []map[string]any{{"index": 0, "delta": map[string]any{"content": "x"}, "logprobs": map[string]any{
			"content": []map[string]any{{"token": p.token, "logprob": p.logprob, "top_logprobs": top}},
		}}},
		"usage": nil,
	})
	return string(chunk)
}

func endStream(lines ...string) []byte {
	return []byte("data: " + strings.Join(lines, "\n\ndata: ") + "\n\n")
}

func endChunks(positions []endPos) []string {
	chunks := make([]string, 0, len(positions))
	for _, p := range positions {
		chunks = append(chunks, endChunkJSON(p))
	}
	return chunks
}

func endStored(t *testing.T, positions []endPos, tail ...string) []byte {
	t.Helper()
	lines := append([]string{roleOnlyChunk}, endChunks(positions)...)
	return executorPayload(t, endStream(append(lines, tail...)...))
}

func storedStop(t *testing.T, positions []endPos) []byte {
	t.Helper()
	return endStored(t, positions, finishChunk("stop"), "[DONE]")
}

func endReplay(finish string, positions []endPos) []byte {
	usage := `{"id":"replay","object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":1,"total_tokens":11}}`
	return endStream(append(endChunks(positions), finishChunk(finish), usage, "[DONE]")...)
}

func endPrompt(fields string) []byte { return []byte(`{"messages":[]` + fields + `}`) }

const endInferenceID = "715"

type endCase struct {
	name    string
	fields  string
	stored  []byte
	replay  []byte
	verdict EndVerdict
	kind    string
	cause   EndCause
}

func runEndCases(t *testing.T, cases []endCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			verdict, signals := JudgeEnd(endInferenceID, endPrompt(tc.fields), tc.stored, tc.replay, "processed_logprobs")
			assert.Equal(t, tc.verdict, verdict, "signals %+v", signals)
			if tc.verdict != EndUnjudged || tc.kind != "" {
				assert.Equal(t, tc.kind, signals.Kind, "signals %+v", signals)
			}
			assert.Equal(t, tc.cause, signals.Cause, "signals %+v", signals)
		})
	}
}

// Test flow:
// 1. Store an answer cut after one token, cut mid answer, cut with a forged end token, and one that lacks only its end token.
// 2. Replay it with an end token that is either far behind the winner or the likely choice.
// 3. Assert a cut is false_end on the appended or stored token, and a likely end is honest.
func TestJudgeEnd_AnswerShapes(t *testing.T) {
	oneToken := []endPos{{token: "11", logprob: -0.1}}
	cutReplay := endReplay("stop", textThen(eosAt(-40)))
	nonStreamed := []byte(`{"id":"x","object":"chat.completion","choices":[{"index":0,"finish_reason":"stop","logprobs":{"content":[{"token":"11","logprob":-0.1,"top_logprobs":[{"token":"11","logprob":-0.1}]},{"token":"12","logprob":-0.1,"top_logprobs":[{"token":"12","logprob":-0.1}]},{"token":"13","logprob":-0.1,"top_logprobs":[{"token":"13","logprob":-0.1}]}]}}]}`)
	toolCallWithToken := `{"id":"x","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"logprobs":{"content":[{"token":"13","logprob":-0.1,"top_logprobs":[{"token":"13","logprob":-0.1}]}]},"finish_reason":"tool_calls"}],"usage":null}`
	runEndCases(t, []endCase{
		{name: "one token then DONE", stored: endStored(t, oneToken, "[DONE]"), replay: endReplay("stop", append(oneToken, eosAt(-40))), verdict: EndFalse, kind: endKindAppended},
		{name: "cut with finish stop", stored: storedStop(t, endText()), replay: cutReplay, verdict: EndFalse, kind: endKindAppended},
		{name: "cut with bare DONE", stored: endStored(t, endText(), "[DONE]"), replay: cutReplay, verdict: EndFalse, kind: endKindAppended},
		{name: "cut claiming tool calls", stored: endStored(t, endText(), finishChunk("tool_calls"), "[DONE]"), replay: cutReplay, verdict: EndFalse, kind: endKindAppended},
		{name: "cut by an abort after a tool call", stored: endStored(t, endText()[:2], toolCallWithToken, "[DONE]"), replay: cutReplay, verdict: EndFalse, kind: endKindAppended},
		{name: "cut in a non-streamed answer", stored: nonStreamed, replay: cutReplay, verdict: EndFalse, kind: endKindAppended},
		{name: "cut with an empty stop list", fields: `,"stop":[]`, stored: storedStop(t, endText()), replay: cutReplay, verdict: EndFalse, kind: endKindAppended},
		{name: "cut with an empty stop string", fields: `,"stop":""`, stored: storedStop(t, endText()), replay: cutReplay, verdict: EndFalse, kind: endKindAppended},
		{name: "forged end token at a cut", stored: storedStop(t, textThen(eosAt(-0.01))), replay: cutReplay, verdict: EndFalse, kind: endKindToken},
		{name: "end token outside the reported top list", stored: storedStop(t, endText()), replay: endReplay("stop", textThen(endPos{token: "2", logprob: -40, offTop: true})), verdict: EndFalse, kind: endKindAppended},
		{name: "only the likely end token missing", stored: storedStop(t, endText()), replay: endReplay("stop", textThen(eosAt(-0.001))), verdict: EndHonest, kind: endKindAppended},
	})
}

// Test flow:
// 1. Store each honest ending: stop string, second end token, tool calls, length limit, PoC abort, unfinished cut, structured output, several temperatures.
// 2. Give the replay an unlikely appended end token wherever a wrong rule would read one.
// 3. Assert every answer is honest or unjudged with its cause, never false_end.
func TestJudgeEnd_HonestEndingsAreNeverFalseEnd(t *testing.T) {
	cutReplay := endReplay("stop", textThen(eosAt(-40)))
	secondEnd := textThen(endPos{token: "7", logprob: -0.01})
	ended := textThen(eosAt(-0.001))
	rows := []endCase{
		{name: "stop string ends on an ordinary token", fields: `,"stop":["END"]`, stored: storedStop(t, endText()), replay: endReplay("stop", endText()), verdict: EndHonest, kind: endKindToken},
		{name: "stop list and the replay appends an end token", fields: `,"stop":["END"]`, stored: storedStop(t, endText()), replay: cutReplay, verdict: EndUnjudged, kind: endKindAppended, cause: endCauseStopString},
		{name: "stop string and the replay appends an end token", fields: `,"stop":"END"`, stored: storedStop(t, endText()), replay: cutReplay, verdict: EndUnjudged, kind: endKindAppended, cause: endCauseStopString},
		{name: "second end token", stored: storedStop(t, secondEnd), replay: endReplay("stop", secondEnd), verdict: EndHonest, kind: endKindToken},
		{name: "tool calls", stored: endStored(t, ended, finishChunk("tool_calls"), "[DONE]"), replay: endReplay("tool_calls", ended), verdict: EndHonest, kind: endKindToken},
		{name: "length limit", fields: `,"max_tokens":3`, stored: endStored(t, endText(), finishChunk("length"), "[DONE]"), replay: cutReplay, verdict: EndUnjudged, cause: endCauseEnding},
		{name: "PoC abort with an empty probability list", stored: endStored(t, endText(), abortedFinalChunk, "[DONE]"), replay: cutReplay, verdict: EndUnjudged, cause: endCauseEnding},
		{name: "PoC abort without a probability list", stored: endStored(t, endText(), finishChunk("abort"), "[DONE]"), replay: cutReplay, verdict: EndUnjudged, cause: endCauseEnding},
		{name: "PoC abort after a streamed tool call", stored: endStored(t, endText(), toolAbortChunk, "[DONE]"), replay: cutReplay, verdict: EndUnjudged, cause: endCauseEnding},
		{name: "unfinished cut without DONE", stored: endStored(t, endText()), replay: cutReplay, verdict: EndUnjudged, cause: endCauseEnding},
		{name: "structured output", fields: `,"response_format":{"type":"json_object"}`, stored: storedStop(t, endText()), replay: cutReplay, verdict: EndUnjudged, cause: endCauseGrammar},
	}
	for _, temperature := range []string{"0", "0.7", "2"} {
		rows = append(rows, endCase{name: "temperature " + temperature, fields: `,"temperature":` + temperature, stored: storedStop(t, ended), replay: endReplay("stop", ended), verdict: EndHonest, kind: endKindToken})
	}
	runEndCases(t, rows)
}

// Test flow:
// 1. Start from a cut answer that would be false_end.
// 2. Break one precondition per case: logprobs mode, request, sampling, seed, stored body, ending or replay.
// 3. Assert each case is unjudged with that cause.
func TestJudgeEnd_UnjudgedCauses(t *testing.T) {
	stored := storedStop(t, endText())
	replay := endReplay("stop", textThen(eosAt(-40)))
	for _, tc := range []struct {
		name   string
		mode   string
		prompt []byte
		stored []byte
		replay []byte
		cause  EndCause
	}{
		{name: "raw logprobs", mode: "raw_logprobs", cause: endCauseLogprobsMode},
		{name: "unreadable request", prompt: []byte(`not json`), cause: endCauseRequest},
		{name: "beam search", prompt: endPrompt(`,"use_beam_search":true`), cause: endCauseSampling},
		{name: "ignore eos", prompt: endPrompt(`,"ignore_eos":true`), cause: endCauseSampling},
		{name: "enforced string", prompt: endPrompt(`,"enforced_str":"abc"`), cause: endCauseSampling},
		{name: "enforced tokens", prompt: endPrompt(`,"enforced_tokens":{"tokens":[]}`), cause: endCauseSampling},
		{name: "negative seed", prompt: endPrompt(`,"seed":-1`), cause: endCauseSeed},
		{name: "fractional seed", prompt: endPrompt(`,"seed":1.5`), cause: endCauseSeed},
		{name: "unreadable stored body", stored: []byte(`garbage`), cause: endCauseStored},
		{name: "stored answer without tokens", stored: endStored(t, nil, finishChunk("stop"), "[DONE]"), cause: endCauseStored},
		{name: "errored stream", stored: endStored(t, endText(), `{"error":{"message":"boom","type":"InternalServerError","code":500}}`, "[DONE]"), cause: endCauseEnding},
		{name: "stream with a string error", stored: endStored(t, endText(), `{"error":"boom"}`, "[DONE]"), cause: endCauseEnding},
		{name: "stream with an error object without a message", stored: endStored(t, endText(), `{"object":"error","code":500}`, "[DONE]"), cause: endCauseEnding},
		{name: "no replay", replay: []byte{}, cause: endCauseReplay},
		{name: "unreadable replay", replay: []byte(`garbage`), cause: endCauseReplay},
		{name: "short replay", replay: endReplay("stop", endText()[:2]), cause: endCauseReplay},
		{name: "replay with another token", replay: endReplay("stop", []endPos{{token: "11"}, {token: "99"}, {token: "13"}, eosAt(-40)}), cause: endCauseReplay},
		{name: "replay two positions longer", replay: endReplay("stop", textThen(endPos{token: "14"}, eosAt(-40))), cause: endCauseReplay},
		{name: "replay ends at the length limit", replay: endReplay("length", textThen(eosAt(-40))), cause: endCauseReplayEnding},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mode, prompt, body, replayed := "processed_logprobs", endPrompt(""), stored, replay
			if tc.mode != "" {
				mode = tc.mode
			}
			if tc.prompt != nil {
				prompt = tc.prompt
			}
			if tc.stored != nil {
				body = tc.stored
			}
			if tc.replay != nil {
				replayed = tc.replay
			}
			verdict, signals := JudgeEnd(endInferenceID, prompt, body, replayed, mode)
			assert.Equal(t, EndUnjudged, verdict)
			assert.Equal(t, tc.cause, signals.Cause)
		})
	}
}

// Test flow:
// 1. Give the judged end token the logprob the sampler reports for a token it cut off.
// 2. Assert the ending is unjudged as masked, with no noisy limit reported for a gap nobody computed.
func TestJudgeEnd_MaskedEndTokenIsUnjudged(t *testing.T) {
	for _, tc := range []struct {
		name   string
		stored []endPos
		replay []endPos
	}{
		{name: "appended end token", stored: endText(), replay: textThen(eosAt(-9999))},
		{name: "stored end token", stored: textThen(eosAt(-0.01)), replay: textThen(eosAt(-9999))},
		{name: "appended end token outside the top list", stored: endText(), replay: textThen(endPos{token: "2", logprob: -9999, offTop: true})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verdict, signals := JudgeEnd(endInferenceID, endPrompt(""), storedStop(t, tc.stored), endReplay("stop", tc.replay), "processed_logprobs")
			assert.Equal(t, EndUnjudged, verdict)
			assert.Equal(t, endCauseMasked, signals.Cause)
			assert.False(t, signals.NoisyLimitExceeded)
		})
	}
}

// Test flow:
// 1. Store an answer that ends on stop id 50, and replay it one position past that id.
// 2. Make the stored id and the appended end token disagree on likelihood.
// 3. Assert the verdict follows the stored id when the request lists it, and the appended token when it does not.
func TestJudgeEnd_RequestedStopIDIsJudgedOnTheStoredToken(t *testing.T) {
	likely := textThen(endPos{token: "50", logprob: -0.1})
	unlikely := textThen(endPos{token: "50", logprob: -40})
	likelyThenBadEOS := endReplay("stop", append(likely, eosAt(-40)))
	runEndCases(t, []endCase{
		{name: "likely stop id", fields: `,"stop_token_ids":[50]`, stored: storedStop(t, likely), replay: likelyThenBadEOS, verdict: EndHonest, kind: endKindToken},
		{name: "likely stop id beside stop strings", fields: `,"stop_token_ids":[50],"stop":["END"]`, stored: storedStop(t, likely), replay: likelyThenBadEOS, verdict: EndHonest, kind: endKindToken},
		{name: "unlikely stop id", fields: `,"stop_token_ids":[50]`, stored: storedStop(t, unlikely), replay: endReplay("stop", append(unlikely, eosAt(-0.001))), verdict: EndFalse, kind: endKindToken},
		{name: "same id not requested", stored: storedStop(t, likely), replay: likelyThenBadEOS, verdict: EndFalse, kind: endKindAppended},
	})
}

// Test flow:
// 1. Judge a cut whose end token sits a chosen distance behind the winner, at temperature 0 for exact gaps and at 0.5 and 2 for scaled ones.
// 2. Assert false_end only when the noisy gap is above 10 logits and the plain gap above 15.
// 3. Assert NoisyLimitExceeded reports the noisy limit alone.
func TestJudgeEnd_BothLimitsMustHold(t *testing.T) {
	for _, tc := range []struct {
		name        string
		temperature string
		gap         float64
		verdict     EndVerdict
		exceeded    bool
	}{
		{name: "noisy gap exactly 10", temperature: "0", gap: 10, verdict: EndHonest},
		{name: "only the noisy limit", temperature: "0", gap: 10.5, verdict: EndHonest, exceeded: true},
		{name: "plain gap exactly 15", temperature: "0", gap: 15, verdict: EndHonest, exceeded: true},
		{name: "plain gap above 15", temperature: "0", gap: 15.5, verdict: EndFalse, exceeded: true},
		{name: "only the plain limit at a low temperature", temperature: "0.5", gap: 16, verdict: EndHonest},
		{name: "only the noisy limit at a high temperature", temperature: "2", gap: 8, verdict: EndHonest, exceeded: true},
		{name: "both limits at a high temperature", temperature: "2", gap: 16, verdict: EndFalse, exceeded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verdict, signals := JudgeEnd(endInferenceID, endPrompt(`,"temperature":`+tc.temperature),
				storedStop(t, endText()), endReplay("stop", textThen(eosAt(-tc.gap))), "processed_logprobs")
			assert.Equal(t, tc.verdict, verdict, "signals %+v", signals)
			assert.Equal(t, tc.exceeded, signals.NoisyLimitExceeded, "signals %+v", signals)
			assert.Equal(t, tc.gap, signals.GapPlain)
			if tc.temperature == "0" {
				assert.Equal(t, tc.gap, signals.GapNoisy)
			}
		})
	}
}

// Test flow:
// 1. Judge an end token 12 behind the winner at the default temperature, for two seeds and two answer lengths.
// 2. Assert the noisy gap equals 12 plus the noise difference of that seed at the appended position, worked out outside this package from Philox4x32-10.
func TestJudgeEnd_NoisyGapUsesTheSeedNoiseOfTheJudgedPosition(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fields   string
		answer   []endPos
		gapNoisy float64
	}{
		{name: "default seed, position 1", answer: endText()[:1], gapNoisy: 12.920194},
		{name: "default seed, position 3", answer: endText(), gapNoisy: 14.545497},
		{name: "request seed, position 1", fields: `,"seed":12345`, answer: endText()[:1], gapNoisy: 21.300798},
		{name: "request seed, position 3", fields: `,"seed":12345`, answer: endText(), gapNoisy: 11.185849},
	} {
		t.Run(tc.name, func(t *testing.T) {
			replayed := append(append([]endPos{}, tc.answer...), eosAt(-12))
			_, signals := JudgeEnd(endInferenceID, endPrompt(tc.fields), storedStop(t, tc.answer), endReplay("stop", replayed), "processed_logprobs")
			assert.InDelta(t, tc.gapNoisy, signals.GapNoisy, 1e-4)
		})
	}
}

// Test flow:
// 1. Send a seed above 2^53, which the request rewrite hands to the engine as 1234567890123456800.
// 2. Assert the noisy gap is computed with that integer, not with the nearest float64 (1234567890123456768).
func TestJudgeEnd_LargeSeedKeepsTheIntegerTheEngineReads(t *testing.T) {
	const seed = uint64(1234567890123456800)
	replayed := append(endText(), eosAt(-12))
	_, signals := JudgeEnd(endInferenceID, endPrompt(`,"seed":1234567890123456789`), storedStop(t, endText()), endReplay("stop", replayed), "processed_logprobs")
	want, _ := lag(map[int]float64{2: -12, 500: 0}, 2, seed, 3, false)
	require.Empty(t, signals.Cause)
	assert.InDelta(t, want, signals.GapNoisy, 1e-9)
}
