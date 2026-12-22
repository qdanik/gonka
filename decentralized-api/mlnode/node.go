package mlnode

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"common/logging"
	"decentralized-api/mlnode/client"
	"decentralized-api/observability"
	"github.com/productscience/inference/x/inference/types"
)

// nodeDeps is what every node shares.
type nodeDeps struct {
	cfg       Config
	restarts  *restartTracker
	ledger    *validationLedger
	events    *hub
	fleetSize func() int
	transport *client.Transports
}

type capabilityReading struct {
	value  bool
	known  bool
	readAt time.Time
}

// capabilityAt returns the capability as of now: a reading older than [capabilityMaxAge] fails closed.
func capabilityAt(c capabilityReading, now time.Time) Capability {
	switch {
	case !c.known, now.Sub(c.readAt) > capabilityMaxAge:
		return CapabilityUnknown
	case c.value:
		return CapabilityYes
	default:
		return CapabilityNo
	}
}

// nodeView is what routing reads without a lock.
type nodeView struct {
	status        Status
	capability    capabilityReading
	maxConcurrent int
}

// noActionError is the last action error of a node whose last action succeeded.
const noActionError = ""

// node runs one ML node: probes it, keeps its verdict and plans and runs actions. Its mutex guards every field except view.
type node struct {
	deps *nodeDeps
	view atomic.Pointer[nodeView]
	// kick wakes the serving probe loop when vLLM starts being expected to serve.
	kick        chan struct{}
	controlKick chan struct{}
	streamWake  chan struct{}

	mutex         sync.Mutex
	spec          Spec
	client        *client.Client
	runCtx        context.Context
	stopped       bool
	stopRun       context.CancelFunc
	loops         sync.WaitGroup
	generation    uint64
	verdict       verdict
	progress      nodeProgress
	observed      Mode
	pocStatus     string
	version       string
	loadedModel   string
	capability    capabilityReading
	acting        ActionKind
	cancelAction  context.CancelFunc
	retryAfter    time.Time
	actionEndedAt time.Time
	awaitingState bool
	awaitingVLLM  bool
	lastActionErr string
	published     Status
	// lastTrafficOK is when a real request last succeeded.
	lastTrafficOK time.Time
	// lastServingProbe is when a serving probe last started.
	lastServingProbe  time.Time
	eventStream       int
	streamLive        bool
	streamCancel      context.CancelFunc
	streamBootID      string
	streamLastEventID string
}

func newNode(spec Spec, deps *nodeDeps) *node {
	n := &node{deps: deps, spec: spec, client: client.New(spec.Endpoint, deps.transport), kick: make(chan struct{}, 1), controlKick: make(chan struct{}, 1), streamWake: make(chan struct{}, 1)}
	n.progress.DeployedFingerprint = spec.AppliedFingerprint
	n.mutex.Lock()
	defer n.mutex.Unlock()
	n.publishLocked(time.Now())
	return n
}

// start launches the probe loops. Until then the node only follows what is fed to it.
func (n *node) start(ctx context.Context) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	n.runCtx, n.stopRun = context.WithCancel(ctx)
	runCtx := n.runCtx
	n.loops.Go(func() { n.probeLoop(runCtx, planeControl) })
	n.loops.Go(func() { n.probeLoop(runCtx, planeServing) })
	if n.deps.cfg.EventStreamEnabled && n.deps.transport.Stream != nil {
		n.loops.Go(func() { n.streamLoop(runCtx) })
	}
	n.maybeActLocked(time.Now())
}

// stop ends the node's loops and cancels its action.
func (n *node) stop() {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	n.stopped = true
	if n.stopRun != nil {
		n.stopRun()
	}
}

// wait blocks until the loops and actions have ended, which happens once the context given to start ends.
func (n *node) wait() {
	n.loops.Wait()
}

func (n *node) setSpec(spec Spec) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	wasServing := n.servesVLLMLocked()
	endpointChanged := spec.Endpoint != n.spec.Endpoint
	desiredChanged := !spec.Desired.equal(n.spec.Desired)
	// A running restart redeploys this deployment, so it stays valid while vLLM stays wanted.
	keepsRestart := n.acting == ActionRestart && !endpointChanged && spec.Desired.Mode.runsVLLM() && sameDeployment(spec.Desired.Deployment, n.spec.Desired.Deployment)
	losesJobs := n.spec.Desired.Mode == ModePoCValidate && (spec.Desired.Mode != ModePoCValidate || endpointChanged)
	n.spec = spec
	if losesJobs {
		n.dropValidationJobsLocked()
	}
	if endpointChanged {
		n.client = client.New(spec.Endpoint, n.deps.transport)
		n.setVerdictLocked(verdict{})
		n.observed = ModeUnknown
		n.pocStatus = pocStatusUnknown
		n.capability = capabilityReading{}
		n.progress = nodeProgress{}
		n.lastTrafficOK = time.Time{}
		n.lastServingProbe = time.Time{}
		n.resetStreamLocked()
	}
	if endpointChanged || desiredChanged {
		n.retryAfter = time.Time{}
		n.awaitingState = false
		n.lastActionErr = noActionError
		if !keepsRestart {
			n.generation++
			if n.cancelAction != nil {
				n.cancelAction()
			}
		}
	}
	now := time.Now()
	if desiredChanged && n.progress.RestartPending && !spec.Desired.Mode.runsVLLM() {
		n.setVerdictLocked(restartCancelled(n.verdict, now))
	}
	n.kickServingLocked(wasServing)
	n.publishLocked(now)
	n.maybeActLocked(now)
}

// validating reports whether the node is meant to validate.
func (n *node) validating() bool {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	return n.spec.Desired.Mode == ModePoCValidate
}

// dropValidationJobsLocked forgets the jobs of a node that stopped validating or moved to another endpoint; their verdicts no longer matter and must not cap it or hold its restarts.
func (n *node) dropValidationJobsLocked() {
	n.deps.ledger.DropJobs(n.spec.Node)
	observability.SetMLNodeValidationOutstanding(string(n.spec.Node), 0)
}

func (n *node) probeLoop(ctx context.Context, plane plane) {
	kick := n.controlKick
	if plane == planeServing {
		kick = n.kick
	}
	for {
		n.probeOnce(ctx, plane)
		timer := time.NewTimer(n.probeInterval(plane))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-kick:
			timer.Stop()
		case <-timer.C:
		}
	}
}

func (n *node) servesVLLMLocked() bool {
	return n.spec.Desired.Mode.runsVLLM() && n.observed == ModeInference
}

// kickServingLocked starts a serving probe at once when vLLM becomes expected to serve.
func (n *node) kickServingLocked(wasServing bool) {
	if !wasServing && n.servesVLLMLocked() {
		select {
		case n.kick <- struct{}{}:
		default:
		}
	}
}

// reportOutcome feeds the result of a real inference request.
func (n *node) reportOutcome(o Outcome) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	if n.stopped {
		return
	}
	obs := o.observation()
	if obs.OK {
		n.lastTrafficOK = o.At
	}
	before := n.verdict.window.count(o.At)
	n.applyLocked(obs)
	// A counted error wakes the serving probe, which tells a node that does not answer from a request that failed on its own.
	if n.verdict.window.count(o.At) > before {
		signal(n.kick)
	}
}

// refresh re-evaluates the node without new evidence: a hold may have ended or a count changed.
func (n *node) refresh(extra ...EventKind) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	if n.stopped {
		return
	}
	now := time.Now()
	n.advanceLocked(now, func(prev verdict, cond conditions) verdict { return tickVerdict(prev, now, cond) })
	n.publishLocked(now, extra...)
	n.maybeActLocked(now)
}

// applyLocked feeds one observation, then the serving evidence its state answer carries when vLLM should serve, and publishes and plans once.
func (n *node) applyLocked(obs observation) {
	n.applyEvidenceLocked(obs)
	if unhealthy, ok := inferenceUnhealthyObservation(obs); ok && obs.source == sourceProbe && n.servesVLLMLocked() {
		n.applyEvidenceLocked(unhealthy)
	}
	n.publishLocked(obs.At)
	n.maybeActLocked(obs.At)
}

func (n *node) applyEvidenceLocked(obs observation) {
	lost, goneAfterUp := false, false
	if obs.plane == planeControl && obs.OK {
		if obs.State != nil {
			wasServing := n.servesVLLMLocked()
			ownDoing := n.acting != ActionNone || n.awaitingState
			upUnread := n.acting == ActionNone && n.awaitingState && n.awaitingVLLM
			n.recordStateLocked(obs)
			n.kickServingLocked(wasServing)
			stopped := obs.State.State == client.StateStopped
			lost = wasServing && !ownDoing && stopped
			// The inference up answered with vLLM running, so a first read without it is an exit, whatever was observed before.
			goneAfterUp = upUnread && !n.awaitingState && stopped
		} else if n.capability.known {
			n.capability.readAt = obs.At
		}
	}
	if obs.plane == planeServing && !obs.OK && n.acting.disruptive() {
		obs.CountsAsError = false
	}
	n.advanceLocked(obs.At, func(prev verdict, cond conditions) verdict {
		switch {
		case goneAfterUp:
			prev = oweRestart(prev)
		case lost:
			prev = vllmLost(prev)
		}
		return nextVerdict(prev, obs, cond)
	})
}

func (n *node) recordStateLocked(obs observation) {
	if obs.source == sourceProbe && !obs.Started.Before(n.actionEndedAt) {
		n.awaitingState = false
	}
	n.eventStream = obs.State.EventStreamVersion
	if n.eventStream >= supportedStreamVersion {
		signal(n.streamWake)
	}
	n.version = obs.State.Version
	n.loadedModel = obs.State.LoadedModel
	n.capability = capabilityReading{value: obs.State.PoCValidationInference, known: true, readAt: obs.At}
	switch obs.State.State {
	case client.StateInference:
		n.observed = ModeInference
		if obs.PoC != nil {
			n.pocStatus = obs.PoC.Status
		}
	case client.StatePoW:
		n.observed = ModePoCGenerate
		n.pocStatus = pocStatusUnknown
	case client.StateStopped:
		n.observed = ModeStopped
		n.pocStatus = pocStatusUnknown
	default:
		n.observed = ModeUnknown
	}
}

func (n *node) conditionsLocked(now time.Time) conditions {
	expected := n.spec.Desired.Mode.runsVLLM()
	cond := conditions{VLLMExpected: expected, ServesVLLM: n.servesVLLMLocked(), VLLMStopped: expected && n.observed == ModeStopped}
	if n.deps.ledger.Outstanding(n.spec.Node, now) > 0 {
		cond.Hold = HoldValidation
	} else {
		cond.Hold = n.deps.restarts.Hold(n.spec.Node, now, n.deps.fleetSize())
	}
	return cond
}

// advanceLocked applies step and claims a restart slot when the verdict enters Restarting.
// If another node took the last slot meanwhile, the verdict is recomputed with that hold.
func (n *node) advanceLocked(now time.Time, step func(verdict, conditions) verdict) {
	prev := n.verdict
	cond := n.conditionsLocked(now)
	next := step(prev, cond)
	if next.Health == HealthRestarting && prev.Health != HealthRestarting {
		if hold := n.deps.restarts.Begin(n.spec.Node, now, n.deps.fleetSize()); hold != HoldNone {
			cond.Hold = hold
			next = step(prev, cond)
		} else {
			n.progress.RestartPending = true
		}
	}
	n.setVerdictLocked(next)
	if next.Health == HealthOK && now.Sub(next.Since) >= restartBackoffReset {
		n.deps.restarts.Reset(n.spec.Node)
	}
}

// setVerdictLocked stores a verdict; leaving Restarting before the restart action started gives the fleet slot back.
func (n *node) setVerdictLocked(next verdict) {
	if n.verdict.Health == HealthRestarting && next.Health != HealthRestarting && n.progress.RestartPending {
		n.progress.RestartPending = false
		n.deps.restarts.Abandon(n.spec.Node)
	}
	n.verdict = next
}

func (n *node) maybeActLocked(now time.Time) {
	if n.runCtx == nil || n.runCtx.Err() != nil || n.acting != ActionNone {
		return
	}
	kind := planAction(n.spec.Desired, n.statusLocked(now), n.progress)
	if kind == ActionNone {
		return
	}
	if kind != ActionRestart && (n.awaitingState || now.Before(n.retryAfter)) {
		return
	}
	if kind == ActionRestart {
		n.progress.RestartPending = false
	}
	ctx, cancel := context.WithCancel(n.runCtx)
	n.acting = kind
	if kind == ActionInferenceUp && n.observed == ModeInference {
		n.acting = ActionAwaitModel
	}
	n.cancelAction = cancel
	id, generation, client, desired, progress := n.spec.Node, n.generation, n.client, n.spec.Desired, n.progress
	if kind == ActionRestart {
		logging.Info("ML node restart begun", types.Nodes, "node_id", id, "reason", n.verdict.Reason)
	}
	n.publishLocked(now)
	n.loops.Go(func() {
		defer cancel()
		next, err := runAction(ctx, id, client, kind, desired, progress, func() { n.markDisruptive(generation) })
		n.finishAction(kind, generation, next, err)
	})
}

// markDisruptive publishes that the running InferenceUp is about to take vLLM down.
func (n *node) markDisruptive(generation uint64) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	if n.stopped || generation != n.generation || n.acting != ActionAwaitModel {
		return
	}
	n.acting = ActionInferenceUp
	n.publishLocked(time.Now())
}

func (n *node) finishAction(kind ActionKind, generation uint64, progress nodeProgress, err error) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	if n.stopped {
		// A removed node must not release restart slots that a node with the same id may hold by now.
		return
	}
	now := time.Now()
	stale := generation != n.generation
	shuttingDown := n.runCtx.Err() != nil
	n.actionEndedAt = now
	tookVLLMDown := n.acting.disruptive()
	n.acting = ActionNone
	n.cancelAction = nil
	if kind == ActionRestart {
		switch {
		case stale || !client.Unavailable(err):
			n.deps.restarts.Finish(n.spec.Node, now)
		case errors.Is(err, errStop):
			n.deps.restarts.StopUnanswered(n.spec.Node, now)
		default:
			n.deps.restarts.Interrupted(n.spec.Node, now)
		}
	}

	var extra []EventKind
	switch {
	case errors.Is(err, errDeploymentDeferred) && !stale:
		// The healthy deployment keeps serving, so the node reports no failure and the action is tried again later.
		logging.Info("ML node redeploy deferred", types.Nodes, "node_id", n.spec.Node, "reason", err)
		n.retryAfter = now.Add(actionRetryDelay)
	case err != nil:
		if tookVLLMDown {
			n.awaitingState, n.awaitingVLLM = true, false
		}
		if kind == ActionRestart {
			n.verdict = restartFailed(n.verdict, now, err.Error())
		}
		if !shuttingDown && (kind == ActionRestart || !stale) {
			logging.Warn("ML node action failed", types.Nodes, "node_id", n.spec.Node, "action", kind, "error", err)
		}
		if !stale {
			n.lastActionErr = err.Error()
			n.retryAfter = now.Add(actionRetryDelay)
			extra = append(extra, EventActionFailed)
		}
	case stale:
		if kind == ActionRestart {
			n.verdict = restartFailed(n.verdict, now, "restart superseded")
			logging.Info("ML node restart superseded", types.Nodes, "node_id", n.spec.Node)
		}
	default:
		n.lastActionErr = noActionError
		progress.RestartPending = n.progress.RestartPending
		n.progress = progress
		n.awaitingState, n.awaitingVLLM = true, kind == ActionRestart || kind == ActionInferenceUp
		if kind == ActionRestart {
			n.verdict = restartSucceeded(n.verdict, now)
			logging.Info("ML node restart finished", types.Nodes, "node_id", n.spec.Node)
		}
	}
	n.publishLocked(now, extra...)
	n.maybeActLocked(now)
}

func (n *node) status(now time.Time) Status {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	return n.statusLocked(now)
}

func (n *node) statusLocked(now time.Time) Status {
	status := Status{
		Node:                  n.spec.Node,
		Health:                n.verdict.Health,
		Hold:                  n.verdict.Hold,
		Observed:              n.observed,
		Desired:               n.spec.Desired.Mode,
		PoCStatus:             n.pocStatus,
		Acting:                n.acting,
		Reason:                n.reasonLocked(),
		HealthSince:           n.verdict.Since,
		RecentErrors:          n.verdict.RecentErrors(now),
		ServingUnanswered:     n.verdict.ServingUnanswered(),
		LastControlOK:         n.verdict.lastControlOK,
		LastServingOK:         n.verdict.lastServingOK,
		Version:               n.version,
		LoadedModel:           n.loadedModel,
		DeployedFingerprint:   n.progress.DeployedFingerprint,
		ValidationInference:   capabilityAt(n.capability, now),
		ValidationOutstanding: n.deps.ledger.Outstanding(n.spec.Node, now),
		EventStream:           n.streamLive,
		Revision:              n.published.Revision,
	}
	status.Converged = converged(n.spec.Desired, status, n.progress)
	status.ActionFailed = n.lastActionErr != noActionError && !status.Converged
	return status
}

func (n *node) reasonLocked() string {
	if n.lastActionErr != noActionError {
		return n.lastActionErr
	}
	return n.verdict.Reason
}

func (n *node) currentClient() *client.Client {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	return n.client
}

func (n *node) nodeNum() uint64 {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	return n.spec.NodeNum
}

func (n *node) deploysModel(model string) bool {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	return n.spec.Desired.Deployment.GovernanceID == model
}
