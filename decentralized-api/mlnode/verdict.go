package mlnode

import "time"

// verdict is the health state of one ML node. It is a value: every transition returns a new one.
type verdict struct {
	Health Health
	Hold   HoldReason
	Since  time.Time
	Reason string

	window            errorWindow
	controlMisses     int
	controlSuccesses  int
	controlOK         bool
	servingSeen       bool
	servingProbeOK    bool
	servingUnanswered bool
	restartDone       bool
	restartOwed       bool
	restartDoneAt     time.Time
	lastControlOK     time.Time
	lastServingOK     time.Time
}

// conditions is what the health state machine needs to know besides the evidence.
type conditions struct {
	// VLLMExpected is true when the desired mode keeps vLLM running, so a restart makes sense.
	VLLMExpected bool
	// ServesVLLM is true when vLLM is expected and observed running, so serving evidence applies.
	ServesVLLM bool
	// Hold is what would hold a restart now: backoff, fleet cap or outstanding validation.
	Hold        HoldReason
	VLLMStopped bool
}

// RecentErrors returns the counted errors inside the error window at now.
func (v verdict) RecentErrors(now time.Time) int {
	return v.window.count(now)
}

// nextVerdict applies one observation.
func nextVerdict(prev verdict, obs observation, cond conditions) verdict {
	v := prev
	switch obs.plane {
	case planeControl:
		v = v.withControl(obs)
	case planeServing:
		v = v.withServing(obs)
	}
	return v.settle(obs.At, cond)
}

// tickVerdict re-evaluates the verdict as time passes: an error leaves the window, a hold ends.
func tickVerdict(prev verdict, now time.Time, cond conditions) verdict {
	return prev.settle(now, cond)
}

// restartSucceeded records a finished restart action; the next serving probe confirms it.
func restartSucceeded(prev verdict, now time.Time) verdict {
	if prev.Health != HealthRestarting {
		return prev
	}
	v := prev
	v.restartDone = true
	v.restartDoneAt = now
	v.servingSeen = false
	v.servingProbeOK = false
	return v
}

// restartFailed leaves the node Failing under backoff, and the restart owed until a healthy serving probe or a desired mode without vLLM.
func restartFailed(prev verdict, now time.Time, reason string) verdict {
	if prev.Health != HealthRestarting {
		return prev
	}
	v := prev.to(HealthFailing, now)
	v.Hold = HoldBackoff
	v.Reason = reason
	v.restartOwed = true
	return v
}

// restartCancelled takes a node whose restart has not started out of Restarting, because the desired mode no longer runs vLLM.
func restartCancelled(prev verdict, now time.Time) verdict {
	if prev.Health != HealthRestarting || prev.restartDone {
		return prev
	}
	v := prev.to(HealthFailing, now)
	v.Hold = HoldNotServingMode
	return v
}

// vllmLost records that a serving vLLM went away without dapi's doing; only an OK or Suspect node takes the debt.
func vllmLost(prev verdict) verdict {
	if prev.Health != HealthOK && prev.Health != HealthSuspect {
		return prev
	}
	return oweRestart(prev)
}

// oweRestart records, in any health, that the node owes a restart that backoff and the fleet cap govern.
// The serving evidence from before the loss is dropped, so a vLLM that comes back by itself needs a fresh serving probe to clear the debt.
func oweRestart(prev verdict) verdict {
	v := prev
	v.restartOwed = true
	v.servingSeen = false
	v.servingProbeOK = false
	return v
}

func (v verdict) to(health Health, now time.Time) verdict {
	if v.Health != health {
		v.Health = health
		v.Since = now
	}
	v.Hold = HoldNone
	return v
}

func (v verdict) withControl(obs observation) verdict {
	if obs.OK {
		v.controlMisses = 0
		v.controlSuccesses++
		v.controlOK = true
		v.lastControlOK = obs.At
		return v
	}
	v.controlMisses++
	v.controlSuccesses = 0
	v.controlOK = false
	v.Reason = obs.Reason
	return v
}

func (v verdict) withServing(obs observation) verdict {
	if v.Health == HealthRestarting && (!v.restartDone || (obs.source == sourceProbe && obs.Started.Before(v.restartDoneAt))) {
		return v
	}
	if obs.OK {
		v.lastServingOK = obs.At
		if obs.source == sourceProbe {
			v.servingSeen = true
			v.servingProbeOK = true
		}
		return v
	}
	if obs.CountsAsError {
		v.window = v.window.record(obs.At)
		v.Reason = obs.Reason
	}
	if obs.source == sourceProbe {
		v.servingUnanswered = obs.Unavailable || v.ServingUnanswered()
		v.servingSeen = true
		v.servingProbeOK = false
	}
	return v
}

// ServingUnanswered reports whether the current run of failed serving probes includes one the ML node did not answer at all.
// Only routing reads it; the restart rule does not.
func (v verdict) ServingUnanswered() bool {
	return v.servingUnanswered && v.servingSeen && !v.servingProbeOK
}

func (v verdict) settle(now time.Time, cond conditions) verdict {
	if v.Health == HealthDown {
		if v.controlSuccesses < successesToLeaveDown {
			return v
		}
		v = v.to(HealthUnknown, now)
		v.controlSuccesses = 0
		v.servingSeen = false
		v.servingProbeOK = false
		v.window = errorWindow{}
		return v
	}
	if v.controlMisses >= controlMissesToDown {
		v = v.to(HealthDown, now)
		v.controlSuccesses = 0
		return v
	}
	if v.Health == HealthRestarting {
		return v.settleRestarting(now, cond)
	}
	if v.Health == HealthUnknown {
		if !v.controlOK || (cond.ServesVLLM && !v.servingSeen) {
			return v
		}
		v = v.to(HealthOK, now)
	}

	count := v.window.count(now)
	servingFailed := cond.ServesVLLM && v.servingSeen && !v.servingProbeOK
	clean := count == 0 && v.controlMisses == 0 && v.controlOK && !servingFailed
	// A node that should run vLLM but does not, such as after a failed restart, only leaves Failing through another restart.
	vllmMissing := cond.VLLMExpected && !cond.ServesVLLM
	// Counted errors restart a node only when the latest serving probe also failed, because request errors alone can come from user cancels; a node with no serving plane has no probe to wait for.
	restartRule := count >= errorsToRestart && v.controlOK && (servingFailed || !cond.ServesVLLM)

	if !cond.VLLMExpected || (cond.ServesVLLM && v.servingSeen && v.servingProbeOK) {
		v.restartOwed = false
	}
	switch {
	case v.restartOwed && v.Health != HealthFailing && v.controlOK:
		return v.restartOrHold(now, cond)
	case v.Health == HealthFailing && clean && !vllmMissing && !v.restartOwed:
		return v.to(HealthOK, now)
	case v.Health == HealthFailing:
		if v.controlOK && cond.VLLMExpected && (count > 0 || servingFailed || vllmMissing) {
			return v.restartOrHold(now, cond)
		}
		return v.holding(now, cond)
	case restartRule:
		return v.restartOrHold(now, cond)
	case clean:
		return v.to(HealthOK, now)
	default:
		return v.to(HealthSuspect, now)
	}
}

func (v verdict) settleRestarting(now time.Time, cond conditions) verdict {
	if !v.restartDone {
		return v
	}
	// A serving probe can answer healthy while the ML node already reports vLLM stopped; such an answer confirms nothing, then or later.
	if cond.VLLMStopped {
		v.servingSeen = false
		v.servingProbeOK = false
	}
	if v.controlOK && v.servingProbeOK {
		v = v.to(HealthOK, now)
		v.window = errorWindow{}
		v.restartDone = false
		v.restartOwed = false
		return v
	}
	if now.Sub(v.restartDoneAt) >= restartConfirmTimeout {
		v = v.to(HealthFailing, now)
		v.Hold = HoldBackoff
		v.Reason = "no healthy serving probe after restart"
		v.restartDone = false
		v.restartOwed = true
	}
	return v
}

func (v verdict) restartOrHold(now time.Time, cond conditions) verdict {
	if cond.VLLMExpected && cond.Hold == HoldNone {
		v = v.to(HealthRestarting, now)
		v.restartDone = false
		v.servingSeen = false
		v.servingProbeOK = false
		return v
	}
	return v.holding(now, cond)
}

func (v verdict) holding(now time.Time, cond conditions) verdict {
	hold := cond.Hold
	if !cond.VLLMExpected {
		hold = HoldNotServingMode
	}
	v = v.to(HealthFailing, now)
	v.Hold = hold
	return v
}
