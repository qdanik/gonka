package mlnodelink

import (
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"decentralized-api/mlnodelink/mlnodetest"
)

// Test flow:
// 1. Upsert an inference node whose scripted ML node is healthy, start the link and let the first probes run.
// 2. Assert the node is OK, converged, routable up to its configured limit, and the chain status is INFERENCE.
func TestHealthyInferenceNodeIsRoutable(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		status := r.status("a")
		admission := r.link.Admission("a", ModeInference)

		if status.Health != HealthOK || !status.Converged || !status.Routable() || status.HardwareStatus().String() != "INFERENCE" {
			t.Fatalf("status = %+v", status)
		}
		if !admission.Routable || admission.MaxConcurrent != 8 || admission.Rank != RankNormal {
			t.Fatalf("admission = %+v", admission)
		}
	})
}

// Test flow:
// 1. Start a capable node desired in validation, dispatch one validation job and read admission.
// 2. Record the verdict by node id and read admission again.
// 3. Dispatch another job, move the clock past the five minute expiry, and read admission a third time.
// 4. Assert the cap applies while a job is outstanding, lifts on the very next call after the last verdict, and lifts after the expiry.
func TestAdmissionCapWhileValidationOutstandingLiftsOnVerdictAndExpiry(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", true)
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.start()
		if got := r.link.Admission("a", ModePoCValidate); !got.Routable || got.MaxConcurrent != 8 {
			t.Fatalf("before dispatch: %+v", got)
		}

		if err := r.dispatch("a"); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		capped := r.link.Admission("a", ModePoCValidate)
		r.verdict(1)
		lifted := r.link.Admission("a", ModePoCValidate)

		if !capped.Routable || capped.MaxConcurrent != 2 || capped.Rank != RankValidating {
			t.Fatalf("while outstanding: %+v", capped)
		}
		if !lifted.Routable || lifted.MaxConcurrent != 8 || lifted.Rank != RankNormal {
			t.Fatalf("after the verdict: %+v", lifted)
		}

		if err := r.dispatch("a"); err != nil {
			t.Fatalf("second dispatch: %v", err)
		}
		r.advance(validationJobExpiry - time.Second)
		if got := r.link.Admission("a", ModePoCValidate); got.MaxConcurrent != 2 {
			t.Fatalf("just before expiry: %+v", got)
		}
		r.advance(time.Second + defaultProbeInterval)

		if got := r.link.Admission("a", ModePoCValidate); got.MaxConcurrent != 8 {
			t.Fatalf("after expiry: %+v", got)
		}
	})
}

// Test flow:
// 1. Start a node whose vLLM does not report the validation capability, in the inference phase and then in validation.
// 2. Assert it is routable for inference and not routable for validation.
func TestNodeWithoutCapabilityIsNotRoutableDuringValidation(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		if got := r.link.Admission("a", ModeInference); !got.Routable {
			t.Fatalf("inference phase: %+v", got)
		}

		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.advance(time.Second)

		if got := r.link.Admission("a", ModePoCValidate); got.Routable {
			t.Fatalf("validation phase: %+v", got)
		}
	})
}

// Test flow:
// 1. Make a dispatch fail with a 500 from the ML node.
// 2. Assert the job is not in the ledger, the cap is not applied and the failure did not count against the node.
func TestFailedDispatchIsNeverRecordedNorCounted(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", true)
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/pow/generate", mlnodetest.Reply{Status: http.StatusInternalServerError})
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.start()

		err := r.dispatch("a")

		status := r.status("a")
		if err == nil || status.ValidationOutstanding != 0 || status.RecentErrors != 0 || status.Health != HealthOK {
			t.Fatalf("err = %v, status = %+v", err, status)
		}
		if got := r.link.Admission("a", ModePoCValidate); got.MaxConcurrent != 8 {
			t.Fatalf("admission = %+v", got)
		}
	})
}

// Test flow:
// 1. Start a capable validating node and dispatch one job.
// 2. Make /health fail and report three server errors three seconds apart.
// 3. Assert the node is Failing with a validation hold, not routable, and no restart was sent.
// 4. Record the verdict and assert the restart runs: stop and inference up, then the node is OK again.
func TestRestartWaitsForTheLastVerdictOfAValidatingNode(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", true)
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.start()
		if err := r.dispatch("a"); err != nil {
			t.Fatalf("dispatch: %v", err)
		}

		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{Status: http.StatusServiceUnavailable})
		for i := 0; i < errorsToRestart; i++ {
			r.outcome("a", OutcomeServerError)
			r.advance(3 * time.Second)
		}

		status := r.status("a")
		if status.Health != HealthFailing || status.Hold != HoldValidation || r.link.Admission("a", ModePoCValidate).Routable {
			t.Fatalf("while held: %+v", status)
		}
		if got := r.requests(http.MethodPost, controlURL("a")+"/api/v1/stop"); got != 0 {
			t.Fatalf("%d stop requests while validation was outstanding", got)
		}

		r.verdict(1)
		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{})
		r.advance(time.Second)

		if got := r.requests(http.MethodPost, controlURL("a")+"/api/v1/stop"); got != 1 {
			t.Fatalf("%d stop requests after the verdict, want 1", got)
		}
		if got := r.requests(http.MethodPost, controlURL("a")+"/api/v1/inference/up"); got != 1 {
			t.Fatalf("%d inference up requests after the verdict, want 1", got)
		}
		r.advance(suspectProbeInterval)
		if got := r.status("a").Health; got != HealthOK {
			t.Fatalf("after the restart: %v, want ok", got)
		}
	})
}

// Test flow:
// 1. Make the serving /health of one node hang while its control plane answers.
// 2. Run ten seconds of fake time.
// 3. Assert control probes kept their cadence, the hung probe timed out as a counted error, and the node is Suspect.
func TestHungServingProbeDoesNotDelayControlProbes(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{Hang: true})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		r.advance(10 * time.Second)

		status := r.status("a")
		if got := r.requests(http.MethodGet, controlURL("a")+"/api/v1/state"); got < 4 {
			t.Fatalf("%d control probes in 10 s, want at least 4", got)
		}
		if status.Health != HealthSuspect || status.RecentErrors == 0 {
			t.Fatalf("status = %+v", status)
		}
		if time.Since(status.LastControlOK) > defaultProbeInterval {
			t.Fatalf("last control OK %s ago", time.Since(status.LastControlOK))
		}
	})
}

// Test flow:
// 1. Refuse connections to a node's control port.
// 2. Run five seconds of fake time, which is three suspect probe intervals.
// 3. Assert the node is Down, not routable, and nothing was sent to restart it.
func TestRefusedControlPortMakesTheNodeDownNotRestarted(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Refuse: true})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		r.advance(3 * suspectProbeInterval)

		status := r.status("a")
		if status.Health != HealthDown || status.Routable() || status.HardwareStatus().String() != "FAILED" {
			t.Fatalf("status = %+v", status)
		}
		if got := r.requests(http.MethodPost, controlURL("a")+"/api/v1/stop"); got != 0 {
			t.Fatalf("%d stop requests for a Down node", got)
		}
	})
}

// Test flow:
// 1. Start eight inference nodes whose inference up hangs, and report three server errors to each, three seconds apart.
// 2. Assert only two restarts started and the other six are Failing under the fleet cap.
// 3. Run thirty more seconds and assert no further restart started.
func TestOnlyAQuarterOfTheFleetRestartsAtOnce(t *testing.T) {
	withRig(t, func(r *rig) {
		const fleet = 8
		names := []string{"n0", "n1", "n2", "n3", "n4", "n5", "n6", "n7"}
		for i, name := range names {
			r.scriptHealthy(name, false)
			r.script(http.MethodPost, controlURL(name)+"/api/v1/inference/up", mlnodetest.Reply{Hang: true})
			r.script(http.MethodGet, servingURL(name)+"/health", mlnodetest.Reply{Status: http.StatusServiceUnavailable})
			r.link.Upsert(specFor(name, uint64(i+1), ModeInference))
		}
		r.start()

		for i := 0; i < errorsToRestart; i++ {
			for _, name := range names {
				r.outcome(name, OutcomeServerError)
			}
			r.advance(3 * time.Second)
		}
		r.advance(5 * time.Second)

		stops, held := 0, 0
		for _, name := range names {
			stops += r.requests(http.MethodPost, controlURL(name)+"/api/v1/stop")
			if status := r.status(name); status.Health == HealthFailing && status.Hold == HoldFleetCap {
				held++
			}
		}
		if stops != restartCap(fleet) || held != fleet-restartCap(fleet) {
			t.Fatalf("%d restarts, %d held by the cap; want %d and %d", stops, held, restartCap(fleet), fleet-restartCap(fleet))
		}

		r.advance(30 * time.Second)

		later := 0
		for _, name := range names {
			later += r.requests(http.MethodPost, controlURL(name)+"/api/v1/stop")
		}
		if later != stops {
			t.Fatalf("%d restarts after thirty more seconds, want %d", later, stops)
		}
	})
}

// Test flow:
// 1. Start a node that needs inference up, with an inference up that hangs.
// 2. Change the desired mode to stopped, which bumps the generation.
// 3. Assert the hung action was cancelled and no action is left in flight.
func TestNewGenerationCancelsTheActionInFlight(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: `{"state":"STOPPED","version":"v1"}`})
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/up", mlnodetest.Reply{Hang: true})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		if got := r.status("a").Acting; got != ActionInferenceUp {
			t.Fatalf("acting = %v, want inference up", got)
		}

		r.link.Upsert(specFor("a", 1, ModeStopped))
		r.advance(time.Second)

		status := r.status("a")
		if status.Acting != ActionNone || !status.Converged {
			t.Fatalf("status = %+v", status)
		}
	})
}

// Test flow:
// 1. Start a PoC generation node whose PoC status is idle, then switch the scripted status to GENERATING.
// 2. Run time past several probe intervals.
// 3. Assert the init request was sent once and never repeated for the same stage.
func TestPoCStartIsNotRepeatedForTheSameStage(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/pow/init/generate", mlnodetest.Reply{Body: `{"status":"ok","results":[{"port":1,"status":"ok"}]}`})
		spec := specFor("a", 1, ModePoCGenerate)
		spec.Desired.PoC = &PoCStart{BlockHeight: 100, BlockHash: "hash", PublicKey: "key", CallbackURL: "http://dapi/cb", TotalNodes: 3, NodeNum: 1, Model: testModel, SeqLen: 256}
		r.link.Upsert(spec)
		r.start()
		initURL := controlURL("a") + "/api/v1/inference/pow/init/generate"
		if got := r.requests(http.MethodPost, initURL); got != 1 {
			t.Fatalf("%d init requests at start, want 1", got)
		}

		r.script(http.MethodGet, controlURL("a")+"/api/v1/inference/pow/status", mlnodetest.Reply{Body: `{"status":"GENERATING"}`})
		r.advance(20 * time.Second)

		if got := r.requests(http.MethodPost, initURL); got != 1 {
			t.Fatalf("%d init requests, want 1", got)
		}
		if status := r.status("a"); status.Health != HealthOK || !status.Converged {
			t.Fatalf("status = %+v", status)
		}
	})
}

// Test flow:
// 1. Start two validating nodes, one deploying the model and one deploying another, plus an inference node.
// 2. Ask for the executors of the model.
// 3. Assert only the validating node that deploys the model is listed.
func TestValidationExecutorsAreHealthyValidatingNodesOfTheModel(t *testing.T) {
	withRig(t, func(r *rig) {
		for _, name := range []string{"a", "b", "c"} {
			r.scriptHealthy(name, true)
		}
		other := specFor("b", 2, ModePoCValidate)
		other.Desired.Deployment.GovernanceID = "model-b"
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.link.Upsert(other)
		r.link.Upsert(specFor("c", 3, ModeInference))
		r.start()

		got := r.link.ValidationExecutors(testModel)

		if len(got) != 1 || got[0] != "a" {
			t.Fatalf("executors = %v, want [a]", got)
		}
	})
}

// Test flow:
// 1. Subscribe, start a healthy node, and read the status through Snapshot and Status.
// 2. Remove the node.
// 3. Assert the latest event delivered carries the OK status, Snapshot and Status agree, and the removed node is unknown to admission.
func TestSnapshotStatusAndSubscribeReflectTheVerdict(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		events, cancel := r.link.Subscribe(testSubscriberBuffer)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		var sawOK bool
		for drained := false; !drained; {
			select {
			case event := <-events:
				sawOK = event.Status.Health == HealthOK
				synctest.Wait()
			default:
				drained = true
			}
		}
		snapshot := r.link.Snapshot()
		cancel()

		if !sawOK || len(snapshot) != 1 || snapshot[0].Health != HealthOK || snapshot[0].Node != "a" {
			t.Fatalf("sawOK = %v, snapshot = %+v", sawOK, snapshot)
		}
		r.link.Remove("a")
		if _, found := r.link.Status("a"); found {
			t.Fatal("removed node still has a status")
		}
		if got := r.link.Admission("a", ModeInference); got.Routable {
			t.Fatalf("removed node admitted: %+v", got)
		}
	})
}

// Test flow:
// 1. Start a capable validating node, dispatch a job and see the cap apply and the gauge read one.
// 2. Move the node to inference, which ends its validation.
// 3. Assert the job is dropped without any verdict: no outstanding job, the cap is gone and the gauge reads zero.
func TestLeavingValidationDropsTheJobsAndLiftsTheCap(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", true)
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.start()
		if err := r.dispatch("a"); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if got := r.link.Admission("a", ModePoCValidate); got.MaxConcurrent != 2 || outstandingGauge(t, "a") != 1 {
			t.Fatalf("while outstanding: %+v, gauge %v", got, outstandingGauge(t, "a"))
		}

		r.link.Upsert(specFor("a", 1, ModeInference))
		synctest.Wait()

		if got := r.link.Admission("a", ModeInference); got.MaxConcurrent != 8 || r.status("a").ValidationOutstanding != 0 || outstandingGauge(t, "a") != 0 {
			t.Fatalf("after leaving validation: %+v, outstanding %d, gauge %v", got, r.status("a").ValidationOutstanding, outstandingGauge(t, "a"))
		}
	})
}

// Test flow:
// 1. Keep a handle to a node, remove it from the link, and report three server errors to the stale handle.
// 2. Assert the removed node did not claim a restart slot: a one-node fleet can still begin a restart.
func TestRemovedNodeNeverClaimsARestartSlot(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		stale := r.link.node("a")
		r.link.Remove("a")

		for i := 0; i < errorsToRestart; i++ {
			stale.reportOutcome(Outcome{At: time.Now(), Kind: OutcomeServerError})
			r.advance(3 * time.Second)
		}

		if hold := r.link.deps.restarts.Begin("b", time.Now(), 1); hold != HoldNone {
			t.Fatalf("a removed node holds the restart slot: %v", hold)
		}
	})
}
