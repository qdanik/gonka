package mlnodelink

import (
	"context"
	"net/http"
	"testing"
	"time"

	"decentralized-api/mlnodelink/mlnodeapi"
	"decentralized-api/mlnodelink/mlnodetest"
)

const (
	stateWithPoCStatus    = `{"state":"INFERENCE","version":"v1","poc_status":"GENERATING","inference_healthy":true,"loaded_model":"model-a","poc_validation_inference":true}`
	stateWithIdlePoC      = `{"state":"INFERENCE","version":"v1","poc_status":"IDLE","inference_healthy":true,"loaded_model":"model-a","poc_validation_inference":false}`
	stateWithoutPoCStatus = `{"state":"INFERENCE","version":"v1","loaded_model":"model-a","poc_validation_inference":false}`
	stateInferenceHealthy = `{"state":"INFERENCE","version":"v1","inference_healthy":true,"loaded_model":"model-a","poc_validation_inference":false}`
	stateInferenceDown    = `{"state":"INFERENCE","version":"v1","poc_status":"NO_BACKENDS","inference_healthy":false,"loaded_model":"model-a","poc_validation_inference":false}`
	testProbeTimeout      = time.Second
)

// probeStateWith probes a node whose state answer is stateBody and whose live /pow/status says MIXED.
func probeStateWith(t *testing.T, stateBody string, previousPoCStatus string, afterAction bool) (observation, int) {
	t.Helper()
	fake := mlnodetest.New()
	endpoint := mlnodeapi.Endpoint{ControlURL: controlURL("a"), ServingURL: servingURL("a")}
	fake.Script(http.MethodGet, endpoint.ControlURL+"/api/v1/state", mlnodetest.Reply{Body: stateBody})
	fake.Script(http.MethodGet, endpoint.ControlURL+"/api/v1/inference/pow/status", mlnodetest.Reply{Body: `{"status":"MIXED"}`})
	obs := probeControl(context.Background(), mlnodeapi.New(endpoint, fake.Transports()), testProbeTimeout, previousPoCStatus, afterAction)
	return obs, fake.Count(http.MethodGet, endpoint.ControlURL+"/api/v1/inference/pow/status")
}

// Test flow:
// 1. Probe an ML node whose state answer carries poc_status GENERATING while its /pow/status would say MIXED.
// 2. Assert the observation holds GENERATING and /pow/status was not called.
func TestControlProbeTakesPoCStatusFromState(t *testing.T) {
	obs, statusCalls := probeStateWith(t, stateWithPoCStatus, pocStatusIdle, false)

	if obs.PoC == nil || obs.PoC.Status != pocStatusGenerating {
		t.Fatalf("PoC status %+v, want %s from the state answer", obs.PoC, pocStatusGenerating)
	}
	if statusCalls != 0 {
		t.Errorf("/pow/status called %d times, want 0 when the state answer has poc_status", statusCalls)
	}
}

// Test flow:
// 1. Probe an ML node of an older image whose state answer has no poc_status while its /pow/status says MIXED.
// 2. Assert /pow/status was called once and the observation holds MIXED.
func TestControlProbeFallsBackToPoCStatusEndpointWithoutItInState(t *testing.T) {
	obs, statusCalls := probeStateWith(t, stateWithoutPoCStatus, pocStatusIdle, false)

	if statusCalls != 1 {
		t.Fatalf("/pow/status called %d times, want 1 when the state answer lacks poc_status", statusCalls)
	}
	if obs.PoC == nil || obs.PoC.Status != pocStatusMixed {
		t.Errorf("PoC status %+v, want %s from /pow/status", obs.PoC, pocStatusMixed)
	}
}

// Test flow:
// 1. Probe a node whose state answer says IDLE, or GENERATING right after an action, while /pow/status says MIXED, for each previous PoC status.
// 2. Assert /pow/status is read live exactly when the state answer cannot be trusted: after an action, or IDLE after a status that was not IDLE.
func TestControlProbeReadsPoCStatusLiveWhereTheStateAnswerMayHideAPoC(t *testing.T) {
	cases := []struct {
		name        string
		state       string
		previous    string
		afterAction bool
		want        string
		wantCalls   int
	}{
		{"idle after idle", stateWithIdlePoC, pocStatusIdle, false, pocStatusIdle, 0},
		{"idle after generating", stateWithIdlePoC, pocStatusGenerating, false, pocStatusMixed, 1},
		{"idle after no status", stateWithIdlePoC, pocStatusUnknown, false, pocStatusMixed, 1},
		{"idle right after an action", stateWithIdlePoC, pocStatusIdle, true, pocStatusMixed, 1},
		{"generating right after an action", stateWithPoCStatus, pocStatusGenerating, true, pocStatusMixed, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obs, statusCalls := probeStateWith(t, tc.state, tc.previous, tc.afterAction)

			if statusCalls != tc.wantCalls {
				t.Errorf("/pow/status called %d times, want %d", statusCalls, tc.wantCalls)
			}
			if obs.PoC == nil || obs.PoC.Status != tc.want {
				t.Errorf("PoC status %+v, want %s", obs.PoC, tc.want)
			}
		})
	}
}

// Test flow:
// 1. Run an idle node whose desired mode takes no action on a running PoC, then let its state answer report GENERATING.
// 2. Make the state answer say IDLE while /pow/status says MIXED, as when a backend's status cannot be read, and run past several probes.
// 3. Assert the node is not routable for inference at any point after the PoC started.
func TestStateIdleOverALivePoCKeepsTheNodeOutOfRouting(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.start()
		if !r.link.Admission("a", ModeInference).Routable {
			t.Fatalf("setup: an idle node is not routable: %s", r.link.Admission("a", ModeInference).Reason)
		}
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateWithPoCStatus})
		r.script(http.MethodGet, controlURL("a")+"/api/v1/inference/pow/status", mlnodetest.Reply{Body: `{"status":"GENERATING"}`})
		r.advance(10 * time.Second)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateWithIdlePoC})
		r.script(http.MethodGet, controlURL("a")+"/api/v1/inference/pow/status", mlnodetest.Reply{Body: `{"status":"MIXED"}`})

		for range 6 {
			r.advance(5 * time.Second)
			if admission := r.link.Admission("a", ModeInference); admission.Routable {
				t.Fatal("routable while the live PoC status is MIXED and the state answer says IDLE")
			}
		}
	})
}

// Test flow:
// 1. Run an inference node whose state answer reports inference_healthy true, and one whose answer does not report it, with /health answering.
// 2. Advance past several probes.
// 3. Assert neither node restarted vLLM or left Health OK.
func TestHealthyOrUnreportedInferenceInStateLeavesTheNodeOK(t *testing.T) {
	for name, stateBody := range map[string]string{"reported healthy": stateInferenceHealthy, "not reported": stateWithoutPoCStatus} {
		t.Run(name, func(t *testing.T) {
			withRig(t, func(r *rig) {
				r.scriptHealthy("a", false)
				r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateBody})
				r.link.Upsert(specFor("a", 1, ModeInference))
				r.start()

				r.advance(30 * time.Second)

				if status := r.status("a"); status.Health != HealthOK || r.stops("a") != 0 {
					t.Fatalf("health %v with %d stops, want OK and none", status.Health, r.stops("a"))
				}
			})
		})
	}
}

// Test flow:
// 1. Run an inference node whose state answer reports inference_healthy false while /health keeps answering.
// 2. Advance past the second and third control probe.
// 3. Assert the node restarted vLLM once, which only the state answers can cause.
func TestUnhealthyInferenceInStateRestartsTheNodeWhileHealthAnswers(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateInferenceDown})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		r.advance(10 * time.Second)

		if stops := r.stops("a"); stops != 1 {
			t.Fatalf("vLLM stopped %d times, want 1 restart; health %v", stops, r.status("a").Health)
		}
	})
}

// Test flow:
// 1. Run a healthy inference node and note how many /health probes ran.
// 2. Report a success two seconds into the probe interval and advance to the next probe tick.
// 3. Assert no /health probe ran under the traffic, then advance one more interval with no traffic and assert it ran.
func TestSuccessfulTrafficSuppressesTheServingProbeUntilItStops(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		health := servingURL("a") + "/health"
		if status := r.status("a"); status.Health != HealthOK {
			t.Fatalf("setup: health %v, want OK", status.Health)
		}
		baseline := r.requests(http.MethodGet, health)

		r.advance(2 * time.Second)
		r.outcome("a", OutcomeSuccess)
		r.advance(DefaultConfig().ProbeInterval - 2*time.Second)
		underTraffic := r.requests(http.MethodGet, health)
		r.advance(DefaultConfig().ProbeInterval)

		if underTraffic != baseline {
			t.Errorf("serving probes under traffic: %d, want %d, none beyond the first", underTraffic, baseline)
		}
		if resumed := r.requests(http.MethodGet, health); resumed != baseline+1 {
			t.Errorf("serving probes after the traffic stopped: %d, want %d", resumed, baseline+1)
		}
	})
}

// Test flow:
// 1. Run a healthy inference node and report a success, then a server error before the next probe tick.
// 2. Assert the next tick still probes /health: a failed request makes the node Suspect, which ends the suppression.
// 3. Make /health fail, report two more server errors and assert the node restarts vLLM, so detection under traffic is not delayed.
func TestFailedTrafficEndsTheSuppressionAndStillDrivesARestart(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		health := servingURL("a") + "/health"
		baseline := r.requests(http.MethodGet, health)

		r.advance(time.Second)
		r.outcome("a", OutcomeSuccess)
		r.advance(time.Second)
		r.outcome("a", OutcomeServerError)
		r.advance(DefaultConfig().ProbeInterval - 2*time.Second)
		if probes := r.requests(http.MethodGet, health); probes != baseline+1 {
			t.Fatalf("serving probes after a failed request: %d, want %d", probes, baseline+1)
		}

		r.script(http.MethodGet, health, mlnodetest.Reply{Status: http.StatusServiceUnavailable})
		r.advance(3 * time.Second)
		r.outcome("a", OutcomeServerError)
		r.advance(3 * time.Second)
		r.outcome("a", OutcomeServerError)
		r.advance(3 * time.Second)
		if stops := r.stops("a"); stops != 1 {
			t.Fatalf("vLLM stopped %d times, want 1 restart after three server errors", stops)
		}
	})
}

// Test flow:
// 1. Run a node whose desired mode does not run vLLM while its state answer reports inference_healthy false.
// 2. Advance past enough probes to restart a node that should serve.
// 3. Assert the unhealthy report counted no error: vLLM is not expected to serve.
func TestUnhealthyInferenceInStateIsIgnoredWhileVLLMIsNotWanted(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateInferenceDown})
		r.link.Upsert(specFor("a", 1, ModePoCGenerate))
		r.start()

		r.advance(30 * time.Second)

		if status := r.status("a"); status.Health == HealthSuspect || status.Health == HealthRestarting || status.Health == HealthFailing {
			t.Fatalf("health %v, want no counted error while vLLM is not wanted", status.Health)
		}
	})
}

// Test flow:
// 1. Run a healthy inference node and report a success right after a probe tick.
// 2. Advance exactly one probe interval, the age at which a success stops proving the node serves.
// 3. Assert the tick probed /health.
func TestServingProbeRunsOnceTheLastSuccessIsAProbeIntervalOld(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		health := servingURL("a") + "/health"
		baseline := r.requests(http.MethodGet, health)

		r.outcome("a", OutcomeSuccess)
		r.advance(DefaultConfig().ProbeInterval)

		if probes := r.requests(http.MethodGet, health); probes != baseline+1 {
			t.Fatalf("serving probes %d, want %d", probes, baseline+1)
		}
	})
}

// Test flow:
// 1. Run a healthy inference node and report a client error, then a timeout, in the middle of a probe interval.
// 2. Advance to the next tick each time.
// 3. Assert both ticks probed /health: only a success proves the node serves.
func TestClientErrorAndTimeoutOutcomesDoNotSuppressTheServingProbe(t *testing.T) {
	for name, kind := range map[string]OutcomeKind{"client error": OutcomeClientError, "timeout": OutcomeTimeout} {
		t.Run(name, func(t *testing.T) {
			withRig(t, func(r *rig) {
				r.scriptHealthy("a", false)
				r.link.Upsert(specFor("a", 1, ModeInference))
				r.start()
				health := servingURL("a") + "/health"
				baseline := r.requests(http.MethodGet, health)

				r.advance(2 * time.Second)
				r.outcome("a", kind)
				r.advance(DefaultConfig().ProbeInterval - 2*time.Second)

				if probes := r.requests(http.MethodGet, health); probes != baseline+1 {
					t.Fatalf("serving probes %d, want %d", probes, baseline+1)
				}
			})
		})
	}
}

// Test flow:
// 1. Run a healthy inference node, then make /health answer 503 while a successful request is reported every two seconds.
// 2. Advance for twice the error window.
// 3. Assert vLLM restarted: traffic only stands in for a serving probe for a bounded time.
func TestFailingHealthUnderSuccessfulTrafficStillRestartsTheNode(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{Status: http.StatusServiceUnavailable})

		const trafficSpacing = 2 * time.Second
		for elapsed := time.Duration(0); elapsed < 2*errorWindowSpan; elapsed += trafficSpacing {
			r.outcome("a", OutcomeSuccess)
			r.advance(trafficSpacing)
		}

		if stops := r.stops("a"); stops != 1 {
			t.Fatalf("vLLM stopped %d times, want 1 restart; health %v", stops, r.status("a").Health)
		}
	})
}
