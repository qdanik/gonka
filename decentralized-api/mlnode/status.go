package mlnode

import (
	"time"

	"github.com/productscience/inference/x/inference/types"
)

// Health is the link's verdict on one ML node.
type Health uint8

const (
	// HealthUnknown means no observation yet: not routable, never restarted.
	HealthUnknown Health = iota
	// HealthOK means no counted error in the last [errorWindowSpan].
	HealthOK
	// HealthSuspect means a counted error in the window, a control miss or a failed serving probe: routable, ranked last, unless the last serving probe got no answer at all.
	HealthSuspect
	// HealthFailing means the restart rule is met but the restart is held, a restart failed and waits to be tried again, or the node waits for the control plane or for a serving probe: not routable.
	HealthFailing
	// HealthRestarting means stop and inference up are in flight: not routable.
	HealthRestarting
	// HealthDown means the control plane is silent: not routable, never restarted.
	HealthDown
)

// HoldReason says why a restart of a Failing node waits.
type HoldReason uint8

// Reasons a restart waits; HoldNone means nothing holds it.
const (
	HoldNone HoldReason = iota
	HoldBackoff
	HoldFleetCap
	HoldValidation
	HoldNotServingMode
)

// Capability is the self-reported poc_validation_inference flag, with freshness.
type Capability uint8

// States of the validation-inference capability.
const (
	// CapabilityUnknown means never read, or last read older than [capabilityMaxAge].
	CapabilityUnknown Capability = iota
	CapabilityNo
	CapabilityYes
)

// ActionKind is something the link does to an ML node.
type ActionKind uint8

// String names the action for logs.
func (k ActionKind) String() string {
	names := [...]string{"none", "stop", "inference_up", "keep_inference", "poc_start", "poc_stop", "restart", "await_model"}
	if int(k) >= len(names) {
		return "unknown"
	}
	return names[k]
}

// Actions the link runs against an ML node; ActionNone means it is idle.
const (
	ActionNone ActionKind = iota
	ActionStop
	ActionInferenceUp
	// ActionKeepInference stops a running PoC and leaves vLLM alone.
	ActionKeepInference
	ActionPoCStart
	ActionPoCStop
	ActionRestart
	// ActionAwaitModel is published while an InferenceUp waits for the model; the link never runs it, and vLLM keeps serving.
	ActionAwaitModel
)

// Status is the published state of one ML node.
type Status struct {
	Node   NodeID
	Health Health
	// Hold is why a Failing node's restart waits; HoldNone while it waits for the control plane or for a serving probe.
	Hold HoldReason
	// Observed is the mode the ML node reported at its last control probe.
	Observed Mode
	Desired  Mode
	// PoCStatus is the PoC state the ML node reported at its last control probe.
	PoCStatus string
	// Converged is true when the node is already what Desired asks for and nothing is running on it.
	Converged bool
	// ActionFailed is true when the last action failed and the node is not yet what Desired asks for.
	ActionFailed bool
	Acting       ActionKind
	// Reason is the error of the last failed action, else why the node is in its health.
	Reason            string
	HealthSince       time.Time
	RecentErrors      int
	ServingUnanswered bool
	// LastControlOK and LastServingOK are the times of the last successful probe of each plane.
	LastControlOK time.Time
	LastServingOK time.Time
	Version       string
	LoadedModel   string
	// DeployedFingerprint is the fingerprint of the deployment the link last applied, or the one the spec seeded.
	DeployedFingerprint   string
	ValidationInference   Capability
	ValidationOutstanding int
	EventStream           bool
	// Revision increases on every change of the status.
	Revision uint64
}

// Routable reports whether the node may take inference now, for the desired mode its status carries.
// It ignores the validation cap; see [admit].
func (s Status) Routable() bool {
	return s.refusal(s.Desired) == noRefusal
}

// HardwareStatus maps the status to the chain's node status.
// A healthy node reports the status of its desired mode, so a single error never changes what the chain sees.
// A node whose last action failed reports FAILED until it is what Desired asks for.
func (s Status) HardwareStatus() types.HardwareNodeStatus {
	switch s.Health {
	case HealthUnknown:
		return types.HardwareNodeStatus_UNKNOWN
	case HealthFailing, HealthRestarting, HealthDown:
		return types.HardwareNodeStatus_FAILED
	}
	if s.ActionFailed {
		return types.HardwareNodeStatus_FAILED
	}
	mode := s.Desired
	if mode == ModeUnknown {
		mode = s.Observed
	}
	switch mode {
	case ModeInference:
		return types.HardwareNodeStatus_INFERENCE
	case ModePoCGenerate, ModePoCValidate:
		return types.HardwareNodeStatus_POC
	case ModeStopped:
		return types.HardwareNodeStatus_STOPPED
	default:
		return types.HardwareNodeStatus_UNKNOWN
	}
}

// String returns the lowercase name of the health.
func (h Health) String() string {
	switch h {
	case HealthOK:
		return "ok"
	case HealthSuspect:
		return "suspect"
	case HealthFailing:
		return "failing"
	case HealthRestarting:
		return "restarting"
	case HealthDown:
		return "down"
	default:
		return "unknown"
	}
}
