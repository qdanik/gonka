package engine

import (
	"devshard/cmd/gateway/filters"
	"devshard/cmd/gateway/modalities"
)

// Request is one client request as a race sees it; OnEscrow fires at the last moment a header can still be set, OnOutcome receives the race's final outcome once, Run calls OnFinished exactly once, after the race's last report, and HoldPrompt, when set, counts one more holder of the prompt in Params until its release runs.
type Request struct {
	RequestID               string
	APIKeyID                string
	Model                   string
	Escrow                  string
	InputTokens             uint64
	InputTokensSource       filters.InputTokensSource
	InputTokensFromBytes    uint64
	InputBytes              uint64
	OutputTokens            uint64
	ClientStream            bool
	EmptyAnswerCountsTokens bool
	Media                   modalities.Usage

	Params any

	OnEscrow   func(escrowID string)
	OnOutcome  func(outcome RaceOutcome)
	OnFinished func()
	HoldPrompt func() (release func())
}
