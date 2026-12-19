package mlnodelink

import (
	"net/http"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"decentralized-api/mlnodelink/mlnodetest"
)

// Test flow:
// 1. In a fleet of two where one restart may run, hold the inference up of node a's restart in flight, then remove node a and add it again.
// 2. Restart the new node a, then let the held request of the removed node finish.
// 3. Assert node b is still held by the fleet cap: the removed node's end did not free the slot of the new one.
func TestRemovedNodesRestartEndDoesNotFreeTheSlotOfItsReplacement(t *testing.T) {
	withRig(t, func(r *rig) {
		gate := r.holdFirstAction("/inference/up")
		r.scriptHealthy("a", false)
		r.scriptHealthy("b", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.link.Upsert(specFor("b", 2, ModeInference))
		r.start()
		r.triggerRestart("a")
		<-gate.entered

		r.link.Remove("a")
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/up", mlnodetest.Reply{Hang: true})
		synctest.Wait()
		r.triggerRestart("a")
		gate.open()
		synctest.Wait()
		r.triggerRestart("b")

		if held := r.status("b"); held.Hold != HoldFleetCap {
			t.Fatalf("b: health %v, hold %v, stops %d; want the fleet cap while the new a restarts", held.Health, held.Hold, r.requests(http.MethodPost, controlURL("b")+"/api/v1/stop"))
		}
	})
}

// Test flow:
// 1. Start a node whose inference up never answers, so its deployment is in flight.
// 2. Upsert the same desired state with an empty argument list where it had none.
// 3. Assert the in-flight up was not cancelled and restarted: one up request in total.
func TestEmptyArgsDoNotCountAsAChangedDeployment(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
		up := controlURL("a") + "/api/v1/inference/up"
		r.script(http.MethodPost, up, mlnodetest.Reply{Hang: true})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		if ups := r.requests(http.MethodPost, up); ups != 1 {
			t.Fatalf("setup: %d up requests, want 1 in flight", ups)
		}

		same := specFor("a", 1, ModeInference)
		same.Desired.Deployment.Args = []string{}
		r.link.Upsert(same)
		synctest.Wait()

		if ups := r.requests(http.MethodPost, up); ups != 1 {
			t.Fatalf("up requests = %d, want the in-flight one left alone", ups)
		}
	})
}

// Test flow:
// 1. Run a node, then call Upsert, ReportOutcome and Status from several goroutines while the link stops.
// 2. Run under -race: Stop must return and the goroutines end, and the race detector reports any WaitGroup misuse between actions and Stop.
func TestStopWhileSpecsAndOutcomesArriveEndsCleanly(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		var callers sync.WaitGroup
		for i := range 4 {
			callers.Go(func() {
				for j := range 20 {
					mode := ModeInference
					if (i+j)%2 == 0 {
						mode = ModeStopped
					}
					r.link.Upsert(specFor("a", 1, mode))
					r.outcome("a", OutcomeServerError)
					r.link.Status("a")
					time.Sleep(time.Second)
				}
			})
		}
		r.advance(5 * time.Second)
		r.stop()
		r.link.Stop()
		callers.Wait()
	})
}

// Test flow:
// 1. Run a node and remove it.
// 2. Wait for its loops to end.
// 3. Assert the link no longer lists the removed node as retired.
func TestRemovedNodeLeavesTheRetiredSetOnceItsLoopsEnd(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		r.link.Remove("a")
		synctest.Wait()

		r.link.mutex.Lock()
		retired := len(r.link.retired)
		r.link.mutex.Unlock()
		if retired != 0 {
			t.Fatalf("%d retired nodes after their loops ended, want 0", retired)
		}
	})
}

// Test flow:
// 1. Subscribe to a running link and stop it.
// 2. Assert the subscription channel is closed, so its goroutine ends with the link.
func TestStoppingTheLinkClosesSubscriptions(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		events, _ := r.link.Subscribe(4)

		r.stop()
		r.link.Stop()
		synctest.Wait()

		for open := true; open; {
			_, open = <-events
		}
	})
}
