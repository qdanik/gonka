package completionapi

import (
	"encoding/json"
	"slices"
)

// FinishReasonAbort is the finish_reason vLLM sets on a request it drops, for example when PoC takes the node.
const FinishReasonAbort = "abort"

// FinishReasons returns the finish_reason of every choice that carries one, in stream order.
func FinishReasons(response CompletionResponse) []string {
	var reasons []string
	for _, choice := range choicesOf(response) {
		if choice.FinishReason != "" {
			reasons = append(reasons, choice.FinishReason)
		}
	}
	return reasons
}

// IsAborted reports whether the ML node dropped the request: a choice ended as isAbortChoice says, or the choices carry neither a finish reason nor a token, which is all vLLM streams when it aborts before the first token. A stream with an error event is never aborted.
func IsAborted(response CompletionResponse) bool {
	if streamed, ok := response.(*StreamedCompletionResponse); ok {
		if slices.ContainsFunc(streamed.Lines, carriesError) {
			return false
		}
	}
	choices := choicesOf(response)
	ended := false
	for _, choice := range choices {
		if isAbortChoice(choice) {
			return true
		}
		ended = ended || choice.FinishReason != ""
	}
	return len(choices) > 0 && !ended && len(response.ExtractLogits()) == 0
}

// isAbortChoice matches "abort", and the "tool_calls" vLLM writes over it once it has streamed a tool call: zero new tokens leave a present but empty logprobs list, where a finished answer carries its last token.
func isAbortChoice(choice Choice) bool {
	emptyList := choice.Logprobs.Content != nil && len(choice.Logprobs.Content) == 0
	return choice.FinishReason == FinishReasonAbort || (choice.FinishReason == "tool_calls" && emptyList)
}

// carriesError reports whether line is an error event, whatever shape its error takes.
func carriesError(line string) bool {
	payload, ok := sseDataJSON(line)
	if !ok {
		return false
	}
	var event struct {
		Error  json.RawMessage `json:"error"`
		Object string          `json:"object"`
	}
	return json.Unmarshal(payload, &event) == nil && (carriesValue(event.Error) || event.Object == "error")
}

func choicesOf(response CompletionResponse) []Choice {
	switch r := response.(type) {
	case *JsonCompletionResponse:
		return r.Resp.Choices
	case *StreamedCompletionResponse:
		var choices []Choice
		for _, chunk := range r.Resp.Data {
			choices = append(choices, chunk.Choices...)
		}
		return choices
	}
	return nil
}
