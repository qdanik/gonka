package completionapi

import (
	"encoding/json"
	"slices"
)

// FinishReasonAbort is the finish_reason vLLM sets on a request it drops, for example when PoC takes the node.
const FinishReasonAbort = "abort"

// FinishReasonStop and FinishReasonToolCalls are the finish_reasons of an answer the model ended. vLLM also writes "tool_calls" over an abort: see isAbortChoice.
const (
	FinishReasonStop      = "stop"
	FinishReasonToolCalls = "tool_calls"
)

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

// IsAborted reports whether the ML node dropped the request: a choice ended with "abort", or with "tool_calls" and an empty logprobs list, or no choice carries a finish reason or a logprobs entry. A stream with an error event is not aborted.
func IsAborted(response CompletionResponse) bool {
	if HasErrorEvent(response) {
		return false
	}
	choices := choicesOf(response)
	hasFinishReason := false
	for _, choice := range choices {
		if isAbortChoice(choice) {
			return true
		}
		hasFinishReason = hasFinishReason || choice.FinishReason != ""
	}
	return len(choices) > 0 && !hasFinishReason && len(response.ExtractLogits()) == 0
}

// EndedAbortedWithoutTokens reports an aborted answer with no logprobs entry. An abort with tokens is still signed, even below min_tokens: see devshard/docs/inference-lifecycle.md.
func (rt *ExecutorResponseProcessor) EndedAbortedWithoutTokens() bool {
	if carriesLogprobsEntry(rt.jsonResponseBytes) || slices.ContainsFunc(rt.streamedResponse, func(line string) bool {
		payload, ok := sseDataJSON(line)
		return ok && carriesLogprobsEntry(payload)
	}) {
		return false
	}
	response, err := rt.GetResponse()
	return err == nil && IsAborted(response) && len(response.ExtractLogits()) == 0
}

// carriesLogprobsEntry is a cheap first look at the chat form only. EndedAbortedWithoutTokens decides the rest on the parsed response.
func carriesLogprobsEntry(body []byte) bool {
	var answer struct {
		Choices []struct {
			Logprobs struct {
				Content []struct{} `json:"content"`
			} `json:"logprobs"`
		} `json:"choices"`
	}
	if json.Unmarshal(body, &answer) != nil {
		return false
	}
	for _, choice := range answer.Choices {
		if len(choice.Logprobs.Content) > 0 {
			return true
		}
	}
	return false
}

// HasErrorEvent reports whether a streamed response carries an error event, whatever shape its error takes.
func HasErrorEvent(response CompletionResponse) bool {
	streamed, ok := response.(*StreamedCompletionResponse)
	return ok && slices.ContainsFunc(streamed.Lines, carriesError)
}

// vLLM writes "tool_calls" over "abort" once it has streamed a tool call: zero new tokens then leave a present but empty logprobs list, where a finished answer carries its last token.
func isAbortChoice(choice Choice) bool {
	emptyList := choice.Logprobs.Content != nil && len(choice.Logprobs.Content) == 0
	return choice.FinishReason == FinishReasonAbort || (choice.FinishReason == FinishReasonToolCalls && emptyList)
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
	return json.Unmarshal(payload, &event) == nil && isErrorEvent(event.Error, event.Object)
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
