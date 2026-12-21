package mlnode

import "math"

// Rank orders routable nodes; a lower rank is preferred when the broker's own ordering ties.
type Rank uint8

const (
	// RankNormal is a healthy node with no outstanding validation.
	RankNormal Rank = iota
	// RankValidating is a healthy node with outstanding validation jobs.
	RankValidating
	// RankSuspect is a Suspect node, whatever its validation state.
	RankSuspect
)

// Admission answers whether a node may take one more inference request.
type Admission struct {
	Routable bool
	// MaxConcurrent is the limit routing compares the node's lock count against.
	MaxConcurrent int
	Rank          Rank
	// Reason says why the node is not routable or why it is capped.
	Reason string
}

// validationInferenceCap returns the inference limit of a node with outstanding validation jobs.
func validationInferenceCap(configuredMax int, share float64) int {
	capped := max(minimumValidationInferenceCap, int(math.Floor(float64(configuredMax)*share)))
	return min(capped, configuredMax)
}

// admit applies the admission table to the status of a node and the mode the broker wants it in.
// The status carries a fresh capability and the live count of outstanding validation jobs.
func admit(s Status, desired Mode, configuredMax int, share float64) Admission {
	if reason := s.refusal(desired); reason != noRefusal {
		return Admission{Reason: reason}
	}
	if desired == ModePoCValidate && s.ValidationOutstanding > 0 {
		return Admission{Routable: true, MaxConcurrent: validationInferenceCap(configuredMax, share), Rank: rankOf(s, true), Reason: "capped while validation is outstanding"}
	}
	return Admission{Routable: true, MaxConcurrent: configuredMax, Rank: rankOf(s, false)}
}

// noRefusal is the refusal of a node that may take the request.
const noRefusal = ""

// minimumValidationInferenceCap is the lowest inference limit of a capped node, so that the cap never stops it taking work.
const minimumValidationInferenceCap = 1

// refusal says why the node cannot take an inference request while the broker wants it in desired, or returns "" when it can.
func (s Status) refusal(desired Mode) string {
	if !s.healthRoutable() {
		if s.Health == HealthSuspect {
			return "serving plane not answering"
		}
		return "health " + s.Health.String()
	}
	switch desired {
	case ModeInference:
		if !s.servesInference() {
			return "not serving inference"
		}
	case ModePoCValidate:
		if s.ValidationInference != CapabilityYes {
			return "validation inference not supported"
		}
		if s.Observed != ModeInference || s.Acting.disruptive() {
			return "not serving inference"
		}
	default:
		return "desired mode does not serve inference"
	}
	return noRefusal
}

// healthRoutable lets a Suspect node keep traffic unless its last serving probe got no answer at all.
func (s Status) healthRoutable() bool {
	return s.Health == HealthOK || (s.Health == HealthSuspect && !s.ServingUnanswered)
}

func (s Status) servesInference() bool {
	return s.Observed == ModeInference && !s.pocActive() && !s.Acting.disruptive()
}

func (s Status) pocActive() bool {
	return pocStatusNeedsStop(s.PoCStatus)
}

// disruptive reports whether the action takes vLLM down or brings it up, so the node cannot serve while it runs.
func (k ActionKind) disruptive() bool {
	switch k {
	case ActionStop, ActionInferenceUp, ActionRestart:
		return true
	default:
		return false
	}
}

func rankOf(s Status, validating bool) Rank {
	switch {
	case s.Health == HealthSuspect:
		return RankSuspect
	case validating:
		return RankValidating
	default:
		return RankNormal
	}
}
