package mlnodelink

import (
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"decentralized-api/mlnodelink/mlnodetest"
)

func (r *rig) pendRestart() {
	r.script(http.MethodGet, controlURL("a")+"/api/v1/inference/pow/status", mlnodetest.Reply{Body: `{"status":"GENERATING"}`})
	r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/pow/stop", mlnodetest.Reply{Hang: true})
	r.link.Upsert(specFor("a", 1, ModeInference))
	r.start()
	r.triggerRestart("a")
	if status := r.status("a"); status.Health != HealthRestarting || status.Acting != ActionKeepInference {
		r.t.Fatalf("setup: health %v, acting %v; want a restart waiting behind keep-inference", status.Health, status.Acting)
	}
}

// Test flow:
// 1. In a fleet of two where one restart may run, leave a restart of node a waiting behind a hung PoC stop.
// 2. Move node a to another endpoint, which drops the waiting restart, then trigger a restart of node b.
// 3. Assert b restarts: the slot of the dropped restart was given back.
func TestEndpointChangeGivesBackTheSlotOfAWaitingRestart(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.scriptHealthy("b", false)
		r.scriptHealthy("a2", false)
		r.link.Upsert(specFor("b", 2, ModeInference))
		r.pendRestart()

		moved := specFor("a", 1, ModeInference)
		moved.Endpoint = Endpoint{ControlURL: controlURL("a2"), ServingURL: servingURL("a2")}
		r.link.Upsert(moved)
		synctest.Wait()
		r.triggerRestart("b")

		if stops := r.requests(http.MethodPost, controlURL("b")+"/api/v1/stop"); stops != 1 {
			t.Fatalf("b stopped vLLM %d times, want 1; b is held by %v", stops, r.status("b").Hold)
		}
	})
}

// Test flow:
// 1. Leave a restart of node a waiting behind a hung PoC stop.
// 2. Change the desired mode to Stopped, which does not run vLLM.
// 3. Assert the node is Failing with the not-serving-mode hold instead of still Restarting.
func TestDesiredModeWithoutVLLMCancelsAWaitingRestart(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.pendRestart()

		r.link.Upsert(specFor("a", 1, ModeStopped))
		synctest.Wait()

		status := r.status("a")
		if status.Health != HealthFailing || status.Hold != HoldNotServingMode {
			t.Fatalf("health %v, hold %v; want failing with the not-serving-mode hold", status.Health, status.Hold)
		}
	})
}

// Test flow:
// 1. Read the capability of a node at its reading time, at the maximum age and one nanosecond past it.
// 2. Assert it is the read value up to the maximum age and unknown after, so a stale flag fails closed.
func TestCapabilityFailsClosedPastItsMaxAge(t *testing.T) {
	readAt := time.Unix(1000, 0)
	reading := capabilityReading{value: true, known: true, readAt: readAt}

	if got := capabilityAt(reading, readAt.Add(capabilityMaxAge)); got != CapabilityYes {
		t.Errorf("at the maximum age: %v, want yes", got)
	}
	if got := capabilityAt(reading, readAt.Add(capabilityMaxAge+time.Nanosecond)); got != CapabilityUnknown {
		t.Errorf("past the maximum age: %v, want unknown", got)
	}
}
