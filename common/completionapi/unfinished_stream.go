package completionapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
)

// IsUnfinishedStream reports whether a stored response payload is a stream that carries choices and no sign of an ending. It is part of the MsgErrorMiss consensus rule, so a body that is ambiguous does not count.
func IsUnfinishedStream(payload []byte) bool {
	// A completion that merely has an "events" field beside its choices is not a stream.
	if _, isEnvelope := envelopeEvents(payload); !isEnvelope {
		return false
	}
	var serialized SerializedStreamedResponse
	if err := json.Unmarshal(payload, &serialized); err != nil {
		return false
	}
	return linesEndUnfinished(serialized.Events)
}

// EndedUnfinished is IsUnfinishedStream over what the processor collected.
func (rt *ExecutorResponseProcessor) EndedUnfinished() bool {
	return rt.jsonResponseBytes == nil && linesEndUnfinished(rt.streamedResponse)
}

// linesEndUnfinished scans from the end, so a stream closed by [DONE] is answered at once.
func linesEndUnfinished(lines []string) bool {
	hasChoices := false
	for i := len(lines) - 1; i >= 0; i-- {
		if data, isData := CutDataPayload(strings.TrimRight(lines[i], "\r")); isData && IsExactDonePayload(data) {
			return false
		}
		payload, ok := sseDataJSON(lines[i])
		if !ok {
			continue
		}
		var chunk struct {
			Choices choicesEnding   `json:"choices"`
			Usage   json.RawMessage `json:"usage"`
			Error   json.RawMessage `json:"error"`
			Object  string          `json:"object"`
		}
		if err := json.Unmarshal(payload, &chunk); err != nil {
			return false
		}
		if isErrorEvent(chunk.Error, chunk.Object) || chunk.Choices.ended || (!chunk.Choices.present && carriesValue(chunk.Usage)) {
			return false
		}
		hasChoices = hasChoices || chunk.Choices.present
	}
	return hasChoices
}

// choicesEnding decodes a choices array one element at a time: the array comes from a peer, and a slice of it would take many times its size on the wire.
type choicesEnding struct {
	present bool
	ended   bool
}

func (c *choicesEnding) UnmarshalJSON(data []byte) error {
	c.present = false
	if string(data) == "null" {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	if start, err := decoder.Token(); err != nil {
		return err
	} else if start != json.Delim('[') {
		return errors.New("choices is not an array")
	}
	type ending struct {
		FinishReason json.RawMessage `json:"finish_reason"`
		StopReason   json.RawMessage `json:"stop_reason"`
	}
	var choice ending
	for decoder.More() {
		choice = ending{}
		if err := decoder.Decode(&choice); err != nil {
			return err
		}
		c.present = true
		c.ended = c.ended || carriesValue(choice.FinishReason) || carriesValue(choice.StopReason)
	}
	return nil
}

func isErrorEvent(errorField json.RawMessage, object string) bool {
	return carriesValue(errorField) || object == "error"
}

// carriesValue treats null and "" as absent.
func carriesValue(raw json.RawMessage) bool {
	value := string(raw)
	return value != "" && value != "null" && value != `""`
}
