package inference

import (
	"fmt"

	"common/vocabulary"
)

// VocabularyResolver returns the vocab size of the model the chain pins for an (epoch, model), or 0 when it is unknown.
// The Hugging Face implementation lives in common/vocabulary, shared with the gateway.
type VocabularyResolver = vocabulary.Resolver

// EndValidationMode says what a validator does with the ending of a passing answer. There is no voting mode yet.
type EndValidationMode string

const (
	EndValidationShadow EndValidationMode = "shadow"
	EndValidationOff    EndValidationMode = "off"
)

// endCausePanic is the metric cause of an ending whose check panicked.
const endCausePanic = "panic"

// ParseEndValidationMode returns EndValidationShadow for an empty value, and also, with an error, for an unknown one.
func ParseEndValidationMode(value string) (EndValidationMode, error) {
	switch mode := EndValidationMode(value); mode {
	case "":
		return EndValidationShadow, nil
	case EndValidationShadow, EndValidationOff:
		return mode, nil
	}
	return EndValidationShadow, fmt.Errorf("unknown mode %q, want %q or %q", value, EndValidationShadow, EndValidationOff)
}
