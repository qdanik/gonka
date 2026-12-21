package client

import "context"

// The values of [State.State].
const (
	StatePoW       = "POW"
	StateInference = "INFERENCE"
	StateStopped   = "STOPPED"
)

// State is the answer of GET /api/v1/state. PoCStatus is the aggregate PoC status, empty outside the inference mode and on images that do not report it. InferenceHealthy is the ML node's own view of its vLLM backends, nil when not reported. EventStreamVersion is the version of GET /api/v1/events, zero on images without the stream.
type State struct {
	State                  string `json:"state"`
	Version                string `json:"version"`
	PoCValidationInference bool   `json:"poc_validation_inference"`
	LoadedModel            string `json:"loaded_model"`
	PoCStatus              string `json:"poc_status,omitempty"`
	InferenceHealthy       *bool  `json:"inference_healthy,omitempty"`
	EventStreamVersion     int    `json:"event_stream,omitempty"`
}

// State reads the ML node's mode and self-reported capabilities from the control plane.
func (c *Client) State(ctx context.Context) (State, error) {
	var state State
	r := c.probe("state", c.endpoint.ControlURL, "/api/v1/state")
	r.result = &state
	return state, c.do(ctx, r)
}
