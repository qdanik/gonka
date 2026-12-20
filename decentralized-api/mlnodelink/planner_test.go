package mlnodelink

import "testing"

var inferenceDesired = Desired{Mode: ModeInference, Deployment: Deployment{LoadModel: "model-a", Fingerprint: "fp1"}}

func healthyStatus(observed Mode) Status {
	return Status{Health: HealthOK, Observed: observed, LoadedModel: "model-a"}
}

// Test flow:
// 1. planAction for a Down and an Unknown node whose mode does not match.
// 2. Assert no action: nothing can reach the node, and an unobserved node is never touched.
func TestPlanDoesNothingForDownOrUnknownNodes(t *testing.T) {
	for _, health := range []Health{HealthDown, HealthUnknown} {
		status := healthyStatus(ModeStopped)
		status.Health = health
		if got := planAction(inferenceDesired, status, nodeProgress{RestartPending: true}); got != ActionNone {
			t.Errorf("health %v: %v, want none", health, got)
		}
	}
}

// Test flow:
// 1. planAction for a node with an action in flight whose mode does not match.
// 2. Assert no action: one action at a time.
func TestPlanWaitsForTheActionInFlight(t *testing.T) {
	status := healthyStatus(ModeStopped)
	status.Acting = ActionInferenceUp

	if got := planAction(inferenceDesired, status, nodeProgress{}); got != ActionNone {
		t.Fatalf("got %v, want none", got)
	}
}

// Test flow:
// 1. planAction for a Restarting node that has a restart pending, then for one whose restart already started.
// 2. Assert a restart is planned once.
func TestPlanRestartsOnceWhenRestartingIsEntered(t *testing.T) {
	status := healthyStatus(ModeInference)
	status.Health = HealthRestarting

	if got := planAction(inferenceDesired, status, nodeProgress{RestartPending: true}); got != ActionRestart {
		t.Fatalf("pending: %v, want restart", got)
	}
	if got := planAction(inferenceDesired, status, nodeProgress{}); got == ActionRestart {
		t.Fatal("a restart that already started was planned again")
	}
}

// Test flow:
// 1. planAction inference for a node already serving the right model, with and without a PoC still running.
// 2. Assert it is kept: no action, or a PoC stop only.
func TestPlanKeepsAHealthyInferenceNode(t *testing.T) {
	status := healthyStatus(ModeInference)
	if got := planAction(inferenceDesired, status, nodeProgress{}); got != ActionNone {
		t.Fatalf("healthy: %v, want none", got)
	}
	status.PoCStatus = pocStatusGenerating
	if got := planAction(inferenceDesired, status, nodeProgress{}); got != ActionKeepInference {
		t.Fatalf("with PoC running: %v, want keep inference", got)
	}
}

// Test flow:
// 1. planAction inference for a Restarting node whose restart action is not pending and whose vLLM is stopped.
// 2. Assert no action: the restart in flight or being confirmed is the only way to bring vLLM back.
func TestPlanLeavesARestartingNodeToItsRestart(t *testing.T) {
	status := healthyStatus(ModeStopped)
	status.Health = HealthRestarting

	if got := planAction(inferenceDesired, status, nodeProgress{}); got != ActionNone {
		t.Fatalf("got %v, want none", got)
	}
}

// Test flow:
// 1. planAction inference for a Failing node whose vLLM is stopped.
// 2. Assert no action: the restart that backoff and the fleet cap govern is the only way to bring it back.
func TestPlanLeavesAFailingNodeToItsRestart(t *testing.T) {
	status := healthyStatus(ModeStopped)
	status.Health = HealthFailing

	if got := planAction(inferenceDesired, status, nodeProgress{}); got != ActionNone {
		t.Fatalf("got %v, want none", got)
	}
}

// Test flow:
// 1. planAction inference for a stopped node, a node serving another model and a node whose deployment fingerprint changed.
// 2. Assert each gets an inference up.
func TestPlanBringsInferenceUp(t *testing.T) {
	if got := planAction(inferenceDesired, healthyStatus(ModeStopped), nodeProgress{}); got != ActionInferenceUp {
		t.Fatalf("stopped: %v, want inference up", got)
	}
	other := healthyStatus(ModeInference)
	other.LoadedModel = "model-b"
	if got := planAction(inferenceDesired, other, nodeProgress{}); got != ActionInferenceUp {
		t.Fatalf("other model: %v, want inference up", got)
	}
	if got := planAction(inferenceDesired, healthyStatus(ModeInference), nodeProgress{DeployedFingerprint: "fp0"}); got != ActionInferenceUp {
		t.Fatalf("changed fingerprint: %v, want inference up", got)
	}
}

// Test flow:
// 1. planAction PoC generation for an idle node, for a node generating the same stage, for one that is generating an older stage, and for a wind-down.
// 2. Assert start, none, start again, and a stop only.
func TestPlanPoCGenerateSkipRuleAndWindDown(t *testing.T) {
	desired := Desired{Mode: ModePoCGenerate, Stage: 200, PoC: &PoCStart{BlockHeight: 200}}
	generating := healthyStatus(ModeInference)
	generating.PoCStatus = pocStatusGenerating

	if got := planAction(desired, healthyStatus(ModeInference), nodeProgress{}); got != ActionPoCStart {
		t.Fatalf("idle: %v, want poc start", got)
	}
	if got := planAction(desired, generating, nodeProgress{PoCStartedStage: 200}); got != ActionNone {
		t.Fatalf("same stage: %v, want none", got)
	}
	if got := planAction(desired, generating, nodeProgress{}); got != ActionNone {
		t.Fatalf("unknown stage after a restart of dapi: %v, want none", got)
	}
	if got := planAction(desired, generating, nodeProgress{PoCStartedStage: 100}); got != ActionPoCStart {
		t.Fatalf("stale stage: %v, want poc start", got)
	}
	windDown := Desired{Mode: ModePoCGenerate, Stage: 200, PoC: &PoCStart{WindDown: true}}
	if got := planAction(windDown, generating, nodeProgress{PoCStartedStage: 200}); got != ActionPoCStop {
		t.Fatalf("wind down: %v, want poc stop", got)
	}
	if got := planAction(windDown, healthyStatus(ModeInference), nodeProgress{}); got != ActionNone {
		t.Fatalf("wind down when idle: %v, want none", got)
	}
}

// Test flow:
// 1. planAction validation for a node whose vLLM is up, once before and once after the stage's stop, and for a node whose vLLM is down.
// 2. Assert a PoC stop once per stage, then nothing, and an inference up when vLLM is not running.
func TestPlanPoCValidateStopsGenerationOncePerStage(t *testing.T) {
	desired := Desired{Mode: ModePoCValidate, Stage: 300, Deployment: Deployment{LoadModel: "model-a"}}

	if got := planAction(desired, healthyStatus(ModeInference), nodeProgress{}); got != ActionPoCStop {
		t.Fatalf("first: %v, want poc stop", got)
	}
	if got := planAction(desired, healthyStatus(ModeInference), nodeProgress{PoCStoppedStage: 300}); got != ActionNone {
		t.Fatalf("after stop: %v, want none", got)
	}
	if got := planAction(desired, healthyStatus(ModeStopped), nodeProgress{}); got != ActionInferenceUp {
		t.Fatalf("vLLM down: %v, want inference up", got)
	}
}

// Test flow:
// 1. planAction a stopped mode for a running node and for a stopped node.
// 2. Assert a stop, then nothing.
func TestPlanStopsARunningNodeWhenStoppedIsDesired(t *testing.T) {
	desired := Desired{Mode: ModeStopped}

	if got := planAction(desired, healthyStatus(ModeInference), nodeProgress{}); got != ActionStop {
		t.Fatalf("running: %v, want stop", got)
	}
	if got := planAction(desired, healthyStatus(ModeStopped), nodeProgress{}); got != ActionNone {
		t.Fatalf("stopped: %v, want none", got)
	}
}

// Test flow:
// 1. planAction for a Restarting node with a pending restart whose desired mode no longer runs vLLM.
// 2. Assert no restart is planned.
func TestPlanDoesNotRestartANodeThatShouldBeStopped(t *testing.T) {
	status := healthyStatus(ModeInference)
	status.Health = HealthRestarting

	for _, mode := range []Mode{ModeStopped, ModePoCGenerate} {
		got := planAction(Desired{Mode: mode, PoC: &PoCStart{}}, status, nodeProgress{RestartPending: true})

		if got == ActionRestart {
			t.Errorf("mode %v: a restart was planned", mode)
		}
	}
}

// Test flow:
// 1. planAction validation for a node that has not stopped PoC this stage, with outstanding jobs, then with none while its PoC is VALIDATING, MIXED or GENERATING.
// 2. Assert no stop while jobs are outstanding and a stop otherwise, so a VALIDATING status left by an earlier process cannot keep the node out of the executors.
func TestPlanPoCValidateNeverStopsOutstandingJobs(t *testing.T) {
	desired := Desired{Mode: ModePoCValidate, Stage: 300, Deployment: Deployment{LoadModel: "model-a"}}

	outstanding := healthyStatus(ModeInference)
	outstanding.PoCStatus = pocStatusValidating
	outstanding.ValidationOutstanding = 2
	if got := planAction(desired, outstanding, nodeProgress{}); got != ActionNone {
		t.Fatalf("outstanding jobs: %v, want none", got)
	}
	for _, pocStatus := range []string{pocStatusValidating, pocStatusMixed, pocStatusGenerating} {
		idle := healthyStatus(ModeInference)
		idle.PoCStatus = pocStatus
		if got := planAction(desired, idle, nodeProgress{}); got != ActionPoCStop {
			t.Fatalf("%s without jobs: %v, want poc stop", pocStatus, got)
		}
	}
}
