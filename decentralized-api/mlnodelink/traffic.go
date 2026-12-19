package mlnodelink

import "time"

// OutcomeKind classifies the result of one real inference request.
type OutcomeKind uint8

// Kinds of inference outcome; OutcomeSuccess is a completed request.
const (
	OutcomeSuccess OutcomeKind = iota
	// OutcomeTransportError is a refused or reset connection, EOF, TLS or dial failure: no response.
	OutcomeTransportError
	// OutcomeServerError is an HTTP 5xx from nginx, the ML node proxy or vLLM.
	OutcomeServerError
	// OutcomeTimeout is a reached deadline or a cancelled caller.
	OutcomeTimeout
	// OutcomeClientError is an HTTP 4xx.
	OutcomeClientError
)

// Outcome is the result of one real inference request to a node.
type Outcome struct {
	At   time.Time
	Kind OutcomeKind
}

// observation turns an outcome into serving-plane evidence.
// Only transport errors and 5xx count; timeouts and 4xx say nothing about the node.
func (o Outcome) observation() observation {
	obs := observation{At: o.At, plane: planeServing, source: sourceTraffic, OK: o.Kind == OutcomeSuccess}
	obs.CountsAsError = o.Kind == OutcomeTransportError || o.Kind == OutcomeServerError
	return obs
}
