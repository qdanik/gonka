package mlnodelink

import (
	"context"
	"time"

	"common/probe"
	"decentralized-api/mlnodelink/mlnodeapi"
	"decentralized-api/observability"
)

// inferenceUnhealthyReason is the reason of a serving observation made from a state answer.
const inferenceUnhealthyReason = "ML node reports its vLLM backends unhealthy"

// probeControl reads the node's state and, when vLLM is the active mode, its PoC status.
// The state answer's status comes from a cache of about 2 s and says IDLE where /pow/status says MIXED for a backend it cannot read, so /pow/status is read live without one, right after an action and for IDLE after a status that was not IDLE.
// A failed PoC status read leaves the observation successful: the state answered.
func probeControl(ctx context.Context, client *mlnodeapi.Client, timeout time.Duration, previousPoCStatus string, afterAction bool) observation {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	started := time.Now()
	state, err := client.State(callCtx)
	if err != nil {
		return failedObservation(planeControl, err, started)
	}
	obs := observation{At: time.Now(), Started: started, plane: planeControl, OK: true, source: sourceProbe, State: &state}
	if state.State != mlnodeapi.StateInference {
		return obs
	}
	idleAfterActive := state.PoCStatus == pocStatusIdle && previousPoCStatus != pocStatusIdle
	if state.PoCStatus == pocStatusUnknown || afterAction || idleAfterActive {
		if poc, err := client.PoCStatus(callCtx); err == nil {
			obs.PoC = &poc
		}
		return obs
	}
	obs.PoC = &mlnodeapi.PoCStatusResponseV2{Status: state.PoCStatus}
	return obs
}

// inferenceUnhealthyObservation is the serving evidence in a control observation whose state reports the vLLM backends down.
func inferenceUnhealthyObservation(control observation) (observation, bool) {
	if control.State == nil || control.State.InferenceHealthy == nil || *control.State.InferenceHealthy {
		return observation{}, false
	}
	return observation{At: control.At, Started: control.Started, plane: planeServing, source: sourceProbe, CountsAsError: true, Reason: inferenceUnhealthyReason}, true
}

// probeServing asks vLLM for /health. A failure, including no answer in time, counts as evidence about the node.
func probeServing(ctx context.Context, client *mlnodeapi.Client, timeout time.Duration) observation {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	started := time.Now()
	if err := client.ServingHealth(callCtx); err != nil {
		obs := failedObservation(planeServing, err, started)
		obs.CountsAsError = true
		return obs
	}
	return observation{At: time.Now(), Started: started, plane: planeServing, OK: true, source: sourceProbe}
}

func failedObservation(plane plane, err error, started time.Time) observation {
	return observation{At: time.Now(), Started: started, plane: plane, source: sourceProbe, Reason: err.Error()}
}

func (n *node) probeInterval() time.Duration {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	switch n.verdict.Health {
	case HealthOK, HealthDown:
		return n.deps.cfg.ProbeInterval
	default:
		return suspectProbeInterval
	}
}

func (n *node) probeOnce(ctx context.Context, plane plane) {
	n.mutex.Lock()
	client := n.client
	now := time.Now()
	shouldProbeServing := n.conditionsLocked(now).ServesVLLM && !n.trafficProvesServingLocked(now)
	if shouldProbeServing {
		n.lastServingProbe = now
	}
	previousPoCStatus, afterAction := n.pocStatus, n.awaitingState
	n.mutex.Unlock()

	var obs observation
	switch {
	case plane == planeControl:
		obs = probeControl(ctx, client, n.deps.cfg.ControlTimeout, previousPoCStatus, afterAction)
	case shouldProbeServing:
		obs = probeServing(ctx, client, n.deps.cfg.ServingTimeout)
	default:
		return
	}
	if ctx.Err() != nil {
		return
	}
	n.mutex.Lock()
	defer n.mutex.Unlock()
	if client == n.client && !n.stopped {
		if plane == planeControl {
			observability.ObserveMLNodePingResult(probe.Result{Key: string(n.spec.Node), Up: obs.OK, Kind: probe.KindHealth, RTT: obs.At.Sub(obs.Started), ConnReused: true, At: obs.At})
		}
		n.applyLocked(obs)
	}
}

// trafficProvesServingLocked reports whether a healthy node serves real requests, which makes a serving probe redundant.
// Any other health keeps probing, because only a probe confirms a node coming back; one failed request already makes the node Suspect.
// A probe still runs once per [servingProbeMaxGap], because a request can succeed while /health fails.
func (n *node) trafficProvesServingLocked(now time.Time) bool {
	return n.verdict.Health == HealthOK && now.Sub(n.lastTrafficOK) < n.deps.cfg.ProbeInterval && now.Sub(n.lastServingProbe) < servingProbeMaxGap
}
