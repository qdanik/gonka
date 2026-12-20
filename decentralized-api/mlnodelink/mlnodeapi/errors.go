package mlnodeapi

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

// Phase names the stage of an HTTP exchange at which a call failed.
type Phase string

// The phases, in the order an exchange passes through them.
const (
	PhaseDNS       Phase = "dns"
	PhaseConnect   Phase = "connect"
	PhaseWrite     Phase = "write"
	PhaseFirstByte Phase = "first_byte"
	PhaseStatus    Phase = "status"
	PhaseBody      Phase = "body"
)

// ErrResponseTooLarge is the cause of a body-phase failure when the ML node's answer exceeds the size the client decodes.
var ErrResponseTooLarge = errors.New("response body too large")

// PhaseError is a failed call to the ML node together with the phase it stalled in.
type PhaseError struct {
	Op    string
	Phase Phase
	After time.Duration
	Err   error
}

// Error describes the call, the phase it stalled in, how long it took and the cause.
func (e *PhaseError) Error() string {
	return fmt.Sprintf("%s failed in %s phase after %s: %v", e.Op, e.Phase, e.After.Round(time.Millisecond), e.Err)
}

// Unwrap returns the cause of the failure.
func (e *PhaseError) Unwrap() error { return e.Err }

// StatusError is a non-2xx answer from the ML node.
type StatusError struct {
	Code int
	Body string
}

// ErrNotImplemented is the cause of a call to an endpoint that the ML node does not serve; an older ML node answers it with 404 or 405.
var ErrNotImplemented = errors.New("endpoint not implemented by the ML node")

// Is reports whether the answer says that the ML node does not serve the endpoint.
func (e *StatusError) Is(target error) bool {
	return target == ErrNotImplemented && (e.Code == http.StatusNotFound || e.Code == http.StatusMethodNotAllowed)
}

// Error reports the status code and the answer body.
func (e *StatusError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.Code, strings.TrimSpace(e.Body))
}
