package mlnode

import (
	"fmt"
	"net/http"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"decentralized-api/mlnode/mlnodetest"

	"github.com/prometheus/client_golang/prometheus"
)

const validationOutstandingMetric = "mlnode_validation_outstanding"

// outstandingGauge reads the node's mlnode_validation_outstanding series from the default registry and reports -1 when the series does not exist.
func outstandingGauge(t *testing.T, node string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != validationOutstandingMetric {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "node_id" && label.GetValue() == node {
					return metric.GetGauge().GetValue()
				}
			}
		}
	}
	return -1
}

// Test flow:
// 1. Start a validating node whose PoC is still generating and whose PoC stop is refused.
// 2. Assert the node is not an executor while its stage stop is not done.
// 3. Let the stop succeed and give the retry time to run.
// 4. Assert the node is listed as an executor.
func TestNodeIsNoExecutorUntilItsStageStopIsDone(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", true)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/inference/pow/status", mlnodetest.Reply{Body: `{"status":"GENERATING"}`})
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/pow/stop", mlnodetest.Reply{Status: http.StatusServiceUnavailable})
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.start()
		r.advance(time.Second)
		if got := r.link.ValidationExecutors(testModel); len(got) != 0 {
			t.Fatalf("executors before the stop: %v, want none", got)
		}

		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/pow/stop", mlnodetest.Reply{Body: `{"status":"stopped"}`})
		r.advance(10 * time.Minute)

		if got := r.link.ValidationExecutors(testModel); !slices.Equal(got, []NodeID{"a"}) {
			t.Fatalf("executors after the stop: %v, want [a]", got)
		}
	})
}

func scriptHealthyAt(r *rig, control, serving, pocStatus string) {
	r.script(http.MethodGet, control+"/api/v1/state", mlnodetest.Reply{Body: fmt.Sprintf(`{"state":"INFERENCE","version":"v1","poc_validation_inference":true,"loaded_model":%q,"poc_status":%q}`, testModel, pocStatus)})
	r.script(http.MethodGet, control+"/api/v1/inference/pow/status", mlnodetest.Reply{Body: fmt.Sprintf(`{"status":%q}`, pocStatus)})
	r.script(http.MethodGet, serving+"/health", mlnodetest.Reply{})
	r.script(http.MethodPost, control+"/api/v1/inference/pow/stop", mlnodetest.Reply{Body: `{"status":"stopped"}`})
	r.script(http.MethodPost, control+"/api/v1/inference/pow/generate", mlnodetest.Reply{Body: `{"status":"queued"}`})
}

// Test flow:
// 1. Start a validating node, dispatch a job and move the node to a new endpoint whose ML node reports VALIDATING.
// 2. Let the link settle on the new endpoint.
// 3. Assert the new endpoint received no PoC stop, so the validation still running there is not aborted.
// 4. Assert the node is an executor.
func TestEndpointChangeDuringValidationSendsNoPoCStop(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", true)
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.start()
		r.advance(time.Second)
		if err := r.dispatch("a"); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		newControl, newServing := controlURL("a")+"/v2", servingURL("a")+"/v2"
		scriptHealthyAt(r, newControl, newServing, "VALIDATING")
		spec := specFor("a", 1, ModePoCValidate)
		spec.Endpoint = Endpoint{ControlURL: newControl, ServingURL: newServing}
		r.link.Upsert(spec)
		r.advance(10 * time.Second)

		if got := r.requests(http.MethodPost, newControl+"/api/v1/inference/pow/stop"); got != 0 {
			t.Fatalf("PoC stops on the new endpoint: %d, want 0", got)
		}
		if got := r.link.ValidationExecutors(testModel); !slices.Equal(got, []NodeID{"a"}) {
			t.Fatalf("executors: %v, want [a]", got)
		}
	})
}

// Test flow:
// 1. Start a link on a validating node whose ML node already reports VALIDATING.
// 2. Let the link settle.
// 3. Assert no PoC stop was sent and the node is an executor.
func TestFreshLinkOnValidatingNodeSendsNoPoCStop(t *testing.T) {
	withRig(t, func(r *rig) {
		scriptHealthyAt(r, controlURL("a"), servingURL("a"), "VALIDATING")
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.start()
		r.advance(10 * time.Second)

		if got := r.requests(http.MethodPost, controlURL("a")+"/api/v1/inference/pow/stop"); got != 0 {
			t.Fatalf("PoC stops: %d, want 0", got)
		}
		if got := r.link.ValidationExecutors(testModel); !slices.Equal(got, []NodeID{"a"}) {
			t.Fatalf("executors: %v, want [a]", got)
		}
	})
}

// Test flow:
// 1. Start a capable and a non-capable validating node and dispatch a job to each.
// 2. Assert only the capable node takes inference, up to the cap, and that it takes up to the full limit after its verdict.
// 3. Make the capable node fail with a job outstanding, assert it is no executor and is not restarted, then record the verdict.
// 4. Assert the restart runs right after the last verdict.
func TestCapableAndNonCapableNodesDuringValidation(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", true)
		r.scriptHealthy("b", false)
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.link.Upsert(specFor("b", 2, ModePoCValidate))
		r.start()
		for _, name := range []string{"a", "b"} {
			if err := r.dispatch(name); err != nil {
				t.Fatalf("dispatch %s: %v", name, err)
			}
		}

		capable, nonCapable := r.link.Admission("a", ModePoCValidate), r.link.Admission("b", ModePoCValidate)
		if !capable.Routable || capable.MaxConcurrent != 2 || nonCapable.Routable {
			t.Fatalf("while outstanding: capable %+v, non-capable %+v", capable, nonCapable)
		}
		r.verdict(1)
		if got := r.link.Admission("a", ModePoCValidate); got.MaxConcurrent != 8 {
			t.Fatalf("after the last verdict: %+v", got)
		}

		if err := r.dispatch("a"); err != nil {
			t.Fatalf("second dispatch: %v", err)
		}
		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{Status: http.StatusServiceUnavailable})
		for i := 0; i < errorsToRestart; i++ {
			r.outcome("a", OutcomeServerError)
			r.advance(3 * time.Second)
		}
		if status := r.status("a"); status.Health != HealthFailing || status.Hold != HoldValidation {
			t.Fatalf("while held: %+v", status)
		}
		if got := r.link.ValidationExecutors(testModel); !slices.Equal(got, []NodeID{"b"}) {
			t.Fatalf("executors with a failing node: %v, want [b]", got)
		}

		r.verdict(1)
		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{})
		r.advance(time.Second)

		if got := r.requests(http.MethodPost, controlURL("a")+"/api/v1/inference/up"); got != 1 {
			t.Fatalf("%d inference up requests after the last verdict, want 1", got)
		}
	})
}

// Test flow:
// 1. Dispatch a job to a validating node and read the gauge.
// 2. Let the job expire without a verdict and read the gauge, then remove the node.
// 3. Assert the gauge reads one, then zero, then the series is gone.
func TestOutstandingGaugeFollowsTheLedgerAndEndsWithTheNode(t *testing.T) {
	const node = "gauge-node"
	withRig(t, func(r *rig) {
		r.scriptHealthy(node, true)
		r.link.Upsert(specFor(node, 1, ModePoCValidate))
		r.start()
		if err := r.dispatch(node); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if got := outstandingGauge(t, node); got != 1 {
			t.Fatalf("after dispatch: gauge %v, want 1", got)
		}

		r.advance(validationJobExpiry + defaultProbeInterval)
		if got := outstandingGauge(t, node); got != 0 {
			t.Fatalf("after expiry: gauge %v, want 0", got)
		}

		r.link.Remove(NodeID(node))
		if got := outstandingGauge(t, node); got != -1 {
			t.Fatalf("after removal: gauge %v, want no series", got)
		}
	})
}

// Test flow:
// 1. Hold a validation request in flight and move the node to inference meanwhile, then let the request finish.
// 2. Assert the job did not come back into the ledger: nothing is outstanding and the gauge reads zero.
func TestDispatchRacingModeExitLeavesNoJob(t *testing.T) {
	const node = "race-exit-node"
	withRig(t, func(r *rig) {
		gate := r.holdFirstAction("/pow/generate")
		r.scriptHealthy(node, true)
		r.link.Upsert(specFor(node, 1, ModePoCValidate))
		r.start()
		done := make(chan error, 1)
		go func() { done <- r.dispatch(node) }()
		<-gate.entered
		r.link.Upsert(specFor(node, 1, ModeInference))
		gate.open()
		if err := <-done; err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		synctest.Wait()

		if got := r.status(node).ValidationOutstanding; got != 0 || outstandingGauge(t, node) != 0 {
			t.Fatalf("outstanding %d, gauge %v; want 0, 0", got, outstandingGauge(t, node))
		}
	})
}

// Test flow:
// 1. Hold a validation request in flight, record its verdict meanwhile, then let the request finish.
// 2. Assert the job is not left in the ledger: a verdict that overtakes the response still releases it.
func TestVerdictOvertakingTheDispatchResponseReleasesTheJob(t *testing.T) {
	const node = "race-verdict-node"
	withRig(t, func(r *rig) {
		gate := r.holdFirstAction("/pow/generate")
		r.scriptHealthy(node, true)
		r.link.Upsert(specFor(node, 1, ModePoCValidate))
		r.start()
		done := make(chan error, 1)
		go func() { done <- r.dispatch(node) }()
		<-gate.entered
		r.verdict(1)
		gate.open()
		if err := <-done; err != nil {
			t.Fatalf("dispatch: %v", err)
		}

		if got := r.status(node).ValidationOutstanding; got != 0 {
			t.Fatalf("outstanding %d after the verdict; want 0", got)
		}
	})
}

// Test flow:
// 1. Dispatch a job to a validating node, then move the node to another endpoint while it stays in validation.
// 2. Assert the job is dropped: the old endpoint's verdict can no longer arrive, so it must not hold the node's PoC stop.
func TestEndpointChangeDropsTheValidationJobs(t *testing.T) {
	const node = "moved-node"
	withRig(t, func(r *rig) {
		r.scriptHealthy(node, true)
		r.scriptHealthy("moved-to", true)
		r.link.Upsert(specFor(node, 1, ModePoCValidate))
		r.start()
		if err := r.dispatch(node); err != nil {
			t.Fatalf("dispatch: %v", err)
		}

		moved := specFor(node, 1, ModePoCValidate)
		moved.Endpoint = Endpoint{ControlURL: controlURL("moved-to"), ServingURL: servingURL("moved-to")}
		r.link.Upsert(moved)

		if got := r.status(node).ValidationOutstanding; got != 0 {
			t.Fatalf("outstanding %d after the endpoint change; want 0", got)
		}
	})
}
