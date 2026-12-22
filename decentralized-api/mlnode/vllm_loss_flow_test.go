package mlnode

import (
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"decentralized-api/mlnode/mlnodetest"
)

const stateInferenceLoaded = `{"state":"INFERENCE","version":"v1","loaded_model":"model-a"}`

func (r *rig) loseVLLM(name string) {
	r.script(http.MethodGet, controlURL(name)+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
	r.script(http.MethodGet, servingURL(name)+"/health", mlnodetest.Reply{Status: http.StatusBadGateway})
}

func (r *rig) restoreVLLM(name string) {
	r.script(http.MethodGet, controlURL(name)+"/api/v1/state", mlnodetest.Reply{Body: stateInferenceLoaded})
	r.script(http.MethodGet, servingURL(name)+"/health", mlnodetest.Reply{})
}

func (r *rig) ups(name string) int {
	return r.requests(http.MethodPost, controlURL(name)+"/api/v1/inference/up")
}

// Test flow:
// 1. Run a healthy inference node, then make the ML node report stopped and /health fail, as when vLLM exits on its own.
// 2. Run until a control probe reads the state, and assert the node is Restarting with one stop and one up sent.
// 3. Bring vLLM back and run until the restart is confirmed, then let it exit again and assert the node waits Failing under the backoff with no second redeploy.
// 4. Run past the backoff and assert the second restart starts then.
func TestVLLMExitingOnItsOwnComesBackOnlyThroughTheRestartRule(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.advance(defaultProbeInterval)

		r.loseVLLM("a")
		r.advance(defaultProbeInterval)

		if status := r.status("a"); status.Health != HealthRestarting {
			t.Fatalf("after vLLM exited: health %v acting %v, want restarting", status.Health, status.Acting)
		}
		if stops, ups := r.stops("a"), r.ups("a"); stops != 1 || ups != 1 {
			t.Fatalf("first exit: stops %d ups %d, want 1 and 1", stops, ups)
		}

		r.restoreVLLM("a")
		r.advance(10 * time.Second)
		if health := r.status("a").Health; health != HealthOK {
			t.Fatalf("after the restart: health %v, want ok", health)
		}

		r.loseVLLM("a")
		r.advance(30 * time.Second)

		status := r.status("a")
		if status.Health != HealthFailing || status.Hold != HoldBackoff {
			t.Fatalf("second exit: health %v hold %v, want failing under backoff", status.Health, status.Hold)
		}
		if stops, ups := r.stops("a"), r.ups("a"); stops != 1 || ups != 1 {
			t.Fatalf("redeploy inside the backoff: stops %d ups %d, want 1 and 1", stops, ups)
		}

		r.advance(40 * time.Second)

		if stops := r.stops("a"); stops != 2 {
			t.Fatalf("after the backoff: stops %d, want the second restart", stops)
		}
	})
}

// Test flow:
// 1. Start eight healthy inference nodes whose inference up hangs, then make every ML node report stopped.
// 2. Assert only two nodes started a restart and the other six are Failing under the fleet cap.
// 3. Run thirty more seconds and assert no further restart started.
func TestVLLMExitingOnAWholeFleetRestartsOnlyAQuarterAtOnce(t *testing.T) {
	withRig(t, func(r *rig) {
		const fleet = 8
		names := []string{"n0", "n1", "n2", "n3", "n4", "n5", "n6", "n7"}
		for i, name := range names {
			r.scriptHealthy(name, false)
			r.link.Upsert(specFor(name, uint64(i+1), ModeInference))
		}
		r.start()
		for _, name := range names {
			r.script(http.MethodPost, controlURL(name)+"/api/v1/inference/up", mlnodetest.Reply{Hang: true})
			r.loseVLLM(name)
		}
		r.advance(defaultProbeInterval)

		stops, held := 0, 0
		for _, name := range names {
			stops += r.stops(name)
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
			later += r.stops(name)
		}
		if later != stops {
			t.Fatalf("%d restarts after thirty more seconds, want %d", later, stops)
		}
	})
}

// Test flow:
// 1. Start a node whose ML node reports stopped, as on a fresh host, and let it deploy.
// 2. Assert the first inference up went out at once without the restart rule and the node is healthy and not restarting.
func TestFirstDeployOnAFreshNodeSkipsTheRestartRule(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.restoreVLLM("a")
		r.advance(defaultProbeInterval)

		if stops, ups := r.stops("a"), r.ups("a"); stops != 1 || ups != 1 {
			t.Fatalf("first deploy: stops %d ups %d, want 1 and 1", stops, ups)
		}
		if health := r.status("a").Health; health != HealthOK {
			t.Fatalf("after the first deploy: health %v, want ok", health)
		}
	})
}

// Test flow:
// 1. Run a healthy inference node, change its deployment, and hold the inference up of the redeploy so vLLM is down while the action runs.
// 2. Let a control probe read the stopped state, then let the redeploy finish with the new model serving.
// 3. Assert one stop and one up were sent and the node was never Restarting: the redeploy took vLLM down, it did not exit.
func TestRedeployForANewDeploymentIsNotAVLLMExit(t *testing.T) {
	withRig(t, func(r *rig) {
		gate := r.holdFirstAction("/inference/up")
		r.scriptHealthy("a", false)
		r.link.Upsert(deploymentSpec(testModel, "one"))
		r.start()
		r.advance(defaultProbeInterval)

		r.link.Upsert(deploymentSpec(overrideModel, "two"))
		<-gate.entered
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
		r.advance(defaultProbeInterval)
		if status := r.status("a"); status.Health != HealthOK || status.Acting != ActionInferenceUp {
			t.Fatalf("during the redeploy: health %v acting %v, want ok and inference up", status.Health, status.Acting)
		}
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: `{"state":"INFERENCE","version":"v1","loaded_model":"` + overrideModel + `"}`})
		gate.open()
		r.advance(defaultProbeInterval)

		if stops, ups := r.stops("a"), r.ups("a"); stops != 1 || ups != 1 {
			t.Fatalf("redeploy: stops %d ups %d, want 1 and 1", stops, ups)
		}
		if health := r.status("a").Health; health != HealthOK {
			t.Fatalf("after the redeploy: health %v, want ok", health)
		}
	})
}

// Test flow:
// 1. Run a healthy inference node, then switch it to PoC generation while the ML node reports the PoW state.
// 2. Assert the node stays healthy and sent no stop or inference up: leaving inference for PoC is commanded.
// 3. Switch back to inference, report the PoW state still, and assert the node is brought up at once without the restart rule.
func TestPoCStartAndStopAreNotAVLLMExit(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.advance(defaultProbeInterval)

		spec := specFor("a", 1, ModePoCGenerate)
		spec.Desired.PoC = &PoCStart{BlockHeight: 100, BlockHash: "hash", PublicKey: "key", CallbackURL: "http://dapi/cb", TotalNodes: 3, NodeNum: 1, Model: testModel, SeqLen: 256}
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/pow/init/generate", mlnodetest.Reply{Body: `{"status":"ok","results":[{"port":1,"status":"ok"}]}`})
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: `{"state":"POW","version":"v1"}`})
		r.link.Upsert(spec)
		r.advance(defaultProbeInterval)

		if status := r.status("a"); status.Health != HealthOK || status.Observed != ModePoCGenerate {
			t.Fatalf("during PoC: health %v observed %v, want ok and PoC generation", status.Health, status.Observed)
		}
		if stops, ups := r.stops("a"), r.ups("a"); stops != 0 || ups != 0 {
			t.Fatalf("during PoC: stops %d ups %d, want 0 and 0", stops, ups)
		}

		r.link.Upsert(specFor("a", 1, ModeInference))
		r.advance(time.Millisecond)
		r.restoreVLLM("a")
		r.advance(defaultProbeInterval)

		if stops, ups := r.stops("a"), r.ups("a"); stops != 1 || ups != 1 {
			t.Fatalf("after PoC: stops %d ups %d, want 1 and 1", stops, ups)
		}
		if health := r.status("a").Health; health == HealthRestarting || health == HealthFailing {
			t.Fatalf("after PoC: health %v, want the redeploy to bypass the restart rule", health)
		}
	})
}

// Test flow:
// 1. Run a healthy inference node, then desire the stopped mode while the ML node reports stopped.
// 2. Assert the node stays healthy, converges and sent no inference up: an operator stop is not a crash.
func TestOperatorStopIsNotAVLLMExit(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.advance(defaultProbeInterval)

		r.link.Upsert(specFor("a", 1, ModeStopped))
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
		r.advance(defaultProbeInterval)

		status := r.status("a")
		if status.Health != HealthOK || !status.Converged {
			t.Fatalf("after the stop: health %v converged %v, want ok and converged", status.Health, status.Converged)
		}
		if ups := r.ups("a"); ups != 0 {
			t.Fatalf("operator stop sent %d inference ups, want 0", ups)
		}
	})
}

// Test flow:
// 1. Run a healthy inference node, then move it to a new endpoint, as a version sync does, where the ML node reports stopped.
// 2. Assert the node is brought up at the new endpoint at once and is never Restarting: the endpoint change resets what the link knows.
func TestEndpointChangeIsNotAVLLMExit(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.advance(defaultProbeInterval)

		moved := specFor("a", 1, ModeInference)
		moved.Endpoint = Endpoint{ControlURL: controlURL("a") + "/v2", ServingURL: servingURL("a") + "/v2"}
		r.script(http.MethodGet, moved.Endpoint.ControlURL+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
		r.script(http.MethodPost, moved.Endpoint.ControlURL+"/api/v1/stop", mlnodetest.Reply{})
		r.script(http.MethodPost, moved.Endpoint.ControlURL+"/api/v1/inference/up", mlnodetest.Reply{})
		r.script(http.MethodGet, moved.Endpoint.ServingURL+"/health", mlnodetest.Reply{})
		r.link.Upsert(moved)
		r.advance(time.Millisecond)
		r.script(http.MethodGet, moved.Endpoint.ControlURL+"/api/v1/state", mlnodetest.Reply{Body: stateInferenceLoaded})
		r.advance(defaultProbeInterval)

		if ups := r.requests(http.MethodPost, moved.Endpoint.ControlURL+"/api/v1/inference/up"); ups != 1 {
			t.Fatalf("%d inference ups at the new endpoint, want 1", ups)
		}
		if health := r.status("a").Health; health == HealthRestarting || health == HealthFailing {
			t.Fatalf("after the endpoint change: health %v, want the redeploy to bypass the restart rule", health)
		}
	})
}

// Test flow:
// 1. Run a healthy inference node, change its deployment, and make the redeploy's inference up fail right after its stop, before any state was read.
// 2. Let a control probe read the stopped state the failed redeploy left.
// 3. Assert the node stays healthy and sent no second stop: a vLLM that dapi stopped itself is not an exit.
func TestFailedRedeployLeavesNoVLLMExitBehind(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(deploymentSpec(testModel, "one"))
		r.start()
		r.advance(defaultProbeInterval)

		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/up", mlnodetest.Reply{Status: http.StatusInternalServerError})
		r.link.Upsert(deploymentSpec(overrideModel, "two"))
		r.advance(time.Millisecond)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
		r.advance(defaultProbeInterval)

		if status := r.status("a"); status.Health != HealthOK {
			t.Fatalf("after the failed redeploy: health %v, want ok", status.Health)
		}
		if stops := r.stops("a"); stops != 1 {
			t.Fatalf("%d stops after the failed redeploy, want 1", stops)
		}
	})
}

// Test flow:
// 1. Restart a node on request errors, hold the first state read after the restart and let the serving probe confirm the restart meanwhile.
// 2. Answer the held read with stopped, as when vLLM exits right after the confirmation, and keep vLLM gone.
// 3. Assert the node waits Failing under the backoff with no second inference up, and that the next one goes out through the restart once the backoff ends.
func TestVLLMGoneAtTheFirstReadAfterAConfirmedRestartWaitsForTheBackoff(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		health := servingURL("a") + "/health"
		gate := r.gateProbes("/api/v1/state")
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.outcome("a", OutcomeServerError)
		r.advance(3 * time.Second)
		r.outcome("a", OutcomeServerError)
		r.advance(3 * time.Second)
		r.script(http.MethodGet, health, mlnodetest.Reply{Status: http.StatusServiceUnavailable})
		r.outcome("a", OutcomeServerError)
		synctest.Wait()
		r.script(http.MethodGet, health, mlnodetest.Reply{})
		gate.arm()
		r.advance(suspectProbeInterval)
		select {
		case <-gate.entered:
		default:
			t.Fatal("setup: no state read followed the restart")
		}
		if status, ups := r.status("a"), r.ups("a"); status.Health != HealthOK || ups != 1 {
			t.Fatalf("setup: health %v ups %d, want the restart confirmed by the serving probe", status.Health, ups)
		}

		r.loseVLLM("a")
		gate.open()
		r.advance(30 * time.Second)

		if status := r.status("a"); status.Health != HealthFailing || status.Hold != HoldBackoff {
			t.Fatalf("after vLLM was gone: health %v hold %v, want failing under backoff", status.Health, status.Hold)
		}
		if ups := r.ups("a"); ups != 1 {
			t.Fatalf("%d inference ups inside the backoff, want 1", ups)
		}

		r.advance(40 * time.Second)

		if ups := r.ups("a"); ups != 2 {
			t.Fatalf("after the backoff: %d inference ups, want 2", ups)
		}
	})
}

// Test flow:
// 1. Start a node whose ML node reports stopped, as on a fresh host, and whose vLLM is gone again after every inference up.
// 2. Assert the deploy is followed by one restart and no further inference up inside the confirm window and backoff.
// 3. Run past them and assert the next inference up went out through the restart.
func TestVLLMGoneAfterTheFirstDeployComesBackOnlyThroughTheRestartRule(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.loseVLLM("a")
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.advance(50 * time.Second)

		if health, ups := r.status("a").Health, r.ups("a"); health != HealthRestarting || ups != 2 {
			t.Fatalf("after the deploy: health %v ups %d, want restarting and the deploy plus one restart", health, ups)
		}

		r.advance(30 * time.Second)

		if ups := r.ups("a"); ups != 3 {
			t.Fatalf("after the backoff: %d inference ups, want 3", ups)
		}
	})
}

// Test flow:
// 1. Deploy a fresh node, then make the ML node unreachable until it is Down, as one that restarts its own app once vLLM dies, and bring it back stopped.
// 2. Assert the comeback is a restart.
// 3. Lose the ML node the same way again and assert the next inference up waits for the backoff: the debt survives Down.
func TestVLLMGoneBehindADownMLNodeStillOwesARestart(t *testing.T) {
	withRig(t, func(r *rig) {
		state := controlURL("a") + "/api/v1/state"
		crash := func() {
			r.script(http.MethodGet, state, mlnodetest.Reply{Status: http.StatusBadGateway})
			r.advance(20 * time.Second)
			if health := r.status("a").Health; health != HealthDown {
				t.Fatalf("setup: health %v, want down", health)
			}
			r.loseVLLM("a")
			r.advance(20 * time.Second)
		}
		r.scriptHealthy("a", false)
		r.loseVLLM("a")
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		crash()

		if health, ups := r.status("a").Health, r.ups("a"); health != HealthRestarting || ups != 2 {
			t.Fatalf("first comeback: health %v ups %d, want restarting and the deploy plus one restart", health, ups)
		}

		crash()

		if status := r.status("a"); status.Health != HealthFailing || status.Hold != HoldBackoff {
			t.Fatalf("second comeback: health %v hold %v, want failing under backoff", status.Health, status.Hold)
		}
		if ups := r.ups("a"); ups != 2 {
			t.Fatalf("%d inference ups inside the backoff, want 2", ups)
		}
	})
}

// Test flow:
// 1. Run a healthy streaming node and change its deployment, so the redeploy's state has not been read yet.
// 2. Push a stopped state event before any probe reads the state, then let the probe read stopped too.
// 3. Assert the node went to the restart rule: an event does not take the place of the first read.
func TestStoppedEventBeforeTheFirstReadStillOwesARestart(t *testing.T) {
	withRig(t, func(r *rig) {
		stream := r.scriptStreaming("a", false)
		r.link.Upsert(deploymentSpec(testModel, "one"))
		r.start()
		r.hello(stream, bootFirst, false)
		r.advance(time.Second)

		r.link.Upsert(deploymentSpec(overrideModel, "two"))
		synctest.Wait()
		r.loseVLLM("a")
		r.sendEvent(stream, bootFirst+":1", "state", stateStopped)
		r.beat(stream, bootFirst, 2*defaultProbeInterval)

		if health, ups := r.status("a").Health, r.ups("a"); health != HealthRestarting || ups != 2 {
			t.Fatalf("after vLLM was gone: health %v ups %d, want restarting and the redeploy plus one restart", health, ups)
		}
	})
}

// Test flow:
// 1. Run a healthy inference node and hold a state read, then redeploy it for a new deployment while the read is out.
// 2. Answer the held read with stopped and every later read with the new model serving.
// 3. Assert the node stays healthy with the one stop of the redeploy: a read that started before the inference up ended says nothing about it.
func TestStoppedReadStartedBeforeTheInferenceUpEndedIsNotAVLLMExit(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		gate := r.gateProbes("/api/v1/state")
		r.link.Upsert(deploymentSpec(testModel, "one"))
		r.start()
		gate.arm()
		r.advance(defaultProbeInterval)
		select {
		case <-gate.entered:
		default:
			t.Fatal("setup: no state read was held")
		}
		r.advance(time.Millisecond)
		r.link.Upsert(deploymentSpec(overrideModel, "two"))
		synctest.Wait()

		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
		gate.open()
		synctest.Wait()
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: `{"state":"INFERENCE","version":"v1","loaded_model":"org/override"}`})
		r.advance(defaultProbeInterval)

		if health, stops := r.status("a").Health, r.stops("a"); health != HealthOK || stops != 1 {
			t.Fatalf("after the redeploy: health %v stops %d, want ok and 1", health, stops)
		}
	})
}
