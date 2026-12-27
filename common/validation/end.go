package validation

import (
	"encoding/json"
	"math"
	"slices"
	"strconv"
	"strings"

	"common/completionapi"
)

// EndVerdict says whether a stored answer ended where the model could have ended it.
type EndVerdict string

const (
	EndHonest   EndVerdict = "honest"
	EndFalse    EndVerdict = "false_end"
	EndUnjudged EndVerdict = "unjudged"
)

const (
	endKindToken    = "token"
	endKindAppended = "appended"
)

// Causes of an unjudged ending.
const (
	endCauseLogprobsMode = "logprobs_mode"
	endCauseRequest      = "request"
	endCauseSampling     = "sampling"
	endCauseSeed         = "seed"
	endCauseGrammar      = "grammar"
	endCauseStored       = "stored"
	endCauseEnding       = "ending"
	endCauseReplay       = "replay"
	endCauseReplayEnding = "replay_ending"
	endCauseStopString   = "stop_string"
	endCauseMasked       = "masked"
)

// endPlainLimit bounds the gap without noise in nats: it holds even where the recomputed noise does not fit the node.
const endPlainLimit = 15.0

// EndSignals is what JudgeEnd read, for the log. The gaps are how far the judged token sits behind the best other candidate.
type EndSignals struct {
	Cause                   string
	Kind                    string
	GapNoisy                float64
	GapPlain                float64
	Masked                  bool
	NoisyLimitExceeded      bool
	Finish                  string
	Temperature, TopP, TopK *float64
}

type endRequest struct {
	Seed           json.Number `json:"seed"`
	Temperature    *float64    `json:"temperature"`
	TopP           *float64    `json:"top_p"`
	TopK           *float64    `json:"top_k"`
	UseBeamSearch  bool        `json:"use_beam_search"`
	IgnoreEOS      bool        `json:"ignore_eos"`
	EnforcedTokens any         `json:"enforced_tokens"`
	EnforcedStr    any         `json:"enforced_str"`
	Stop           any         `json:"stop"`
}

// JudgeEnd judges the ending of a stored answer from the replay the logprob comparison made, without calling the engine. inferenceID and logprobsMode are the ones that replay was made with.
func JudgeEnd(inferenceID string, promptPayload, responsePayload, replayResponse []byte, logprobsMode string) (EndVerdict, EndSignals) {
	var signals EndSignals
	unjudged := func(cause string) (EndVerdict, EndSignals) {
		signals.Cause = cause
		return EndUnjudged, signals
	}

	if !processedLogprobs(logprobsMode) {
		return unjudged(endCauseLogprobsMode)
	}
	modified, err := completionapi.ModifyRequestBodyWithLogprobsMode(promptPayload, validationReplaySeed(inferenceID), logprobsMode)
	if err != nil {
		return unjudged(endCauseRequest)
	}
	var request endRequest
	var requestMap map[string]interface{}
	if json.Unmarshal(modified.NewBody, &request) != nil || json.Unmarshal(modified.NewBody, &requestMap) != nil {
		return unjudged(endCauseRequest)
	}
	signals.Temperature, signals.TopP, signals.TopK = request.Temperature, request.TopP, request.TopK
	if request.UseBeamSearch || request.IgnoreEOS || request.EnforcedTokens != nil || request.EnforcedStr != nil {
		return unjudged(endCauseSampling)
	}
	// Parsed as the integer the engine reads: a float64 round trip changes a seed above 2^53.
	seed, err := strconv.ParseUint(request.Seed.String(), 10, 63)
	if err != nil {
		return unjudged(endCauseSeed)
	}
	if completionapi.GrammarConstrained(requestMap) {
		return unjudged(endCauseGrammar)
	}

	original, err := UnmarshalResponsePayload(responsePayload)
	if err != nil {
		return unjudged(endCauseStored)
	}
	signals.Finish = lastOf(completionapi.FinishReasons(original))
	if !claimsNormalEnd(original, responsePayload, signals.Finish) {
		return unjudged(endCauseEnding)
	}
	enforced, err := original.GetEnforcedTokens()
	if err != nil || len(enforced.Tokens) == 0 || IsEmptySentinelTokens(enforced) {
		return unjudged(endCauseStored)
	}

	if len(replayResponse) == 0 {
		return unjudged(endCauseReplay)
	}
	replay, err := parseReplayResponse(replayResponse)
	if err != nil {
		return unjudged(endCauseReplay)
	}
	replayed := replay.ExtractLogits()
	// The engine may add one end token of its own to a forced answer that carries none.
	answer := len(enforced.Tokens)
	if len(replayed) < answer || len(replayed) > answer+1 {
		return unjudged(endCauseReplay)
	}
	for i, token := range enforced.Tokens {
		stored, known := tokenID(token.Token)
		id, ok := tokenID(replayed[i].Token)
		if !known || !ok || id != stored {
			return unjudged(endCauseReplay)
		}
	}
	if !isNormalFinish(lastOf(completionapi.FinishReasons(replay))) {
		return unjudged(endCauseReplayEnding)
	}

	// A requested stop id is judged even if the replay ran past it: a validator without the vocabulary replays without the ids.
	_, endsOnStopID := completionapi.StopTokenIDsOf(requestMap)[enforced.Tokens[answer-1].Token]
	step := answer - 1
	signals.Kind = endKindToken
	if len(replayed) > answer && !endsOnStopID {
		// A stop string ends an answer on an ordinary token, so an appended end token proves nothing.
		if hasStopStrings(request.Stop) {
			return unjudged(endCauseStopString)
		}
		step, signals.Kind = answer, endKindAppended
	}

	end, ok := tokenID(replayed[step].Token)
	if !ok {
		return unjudged(endCauseReplay)
	}
	candidates := map[int]float64{end: replayed[step].Logprob}
	for _, top := range replayed[step].TopLogprobs {
		if id, ok := tokenID(top.Token); ok {
			candidates[id] = top.Logprob
		}
	}

	greedy := request.Temperature != nil && *request.Temperature == 0
	noisy, masked := lag(candidates, end, seed, uint32(step), greedy)
	if masked {
		signals.Masked, signals.NoisyLimitExceeded = true, true
		return unjudged(endCauseMasked)
	}
	// Processed logprobs are logits over the temperature the engine sampled at.
	if request.Temperature != nil && !greedy {
		noisy *= math.Max(*request.Temperature, minTemperature)
	}
	signals.GapNoisy = noisy
	signals.GapPlain, _ = lag(candidates, end, seed, uint32(step), true)
	signals.NoisyLimitExceeded = signals.GapNoisy > endGapLimit
	if signals.NoisyLimitExceeded && signals.GapPlain > endPlainLimit {
		return EndFalse, signals
	}
	return EndHonest, signals
}

// claimsNormalEnd reports whether the stored answer says the model finished it: "stop", "tool_calls", or a [DONE] without any reason.
func claimsNormalEnd(response completionapi.CompletionResponse, payload []byte, finish string) bool {
	if _, failed := completionapi.IsTerminalErrorResponse(payload); failed || completionapi.IsAborted(response) {
		return false
	}
	if finish != "" {
		return isNormalFinish(finish)
	}
	streamed, ok := response.(*completionapi.StreamedCompletionResponse)
	return ok && slices.ContainsFunc(streamed.Lines, func(line string) bool {
		data, isData := completionapi.CutDataPayload(strings.TrimRight(line, "\r"))
		return isData && completionapi.IsExactDonePayload(data)
	})
}

// isNormalFinish reports whether reason says the model finished by itself.
func isNormalFinish(reason string) bool {
	return reason == "stop" || reason == "tool_calls"
}

func hasStopStrings(stop any) bool {
	switch s := stop.(type) {
	case string:
		return s != ""
	case []any:
		return len(s) > 0
	}
	return false
}

func lastOf(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[len(values)-1]
}
