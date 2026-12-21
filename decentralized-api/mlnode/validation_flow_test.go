package mlnode

import (
	"net/http"
	"testing"
	"time"

	"decentralized-api/mlnode/mlnodetest"
)

// Test flow:
// 1. Start a capable validating node and dispatch a job between two expiry ticks; its verdict never arrives.
// 2. Read admission and status one millisecond before the job is five minutes old, then at exactly five minutes.
// 3. Assert the cap holds before and lifts at the five minute mark, without waiting for the next expiry tick.
func TestLostVerdictHoldsTheCapForExactlyFiveMinutes(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", true)
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.start()
		r.advance(time.Second)
		if err := r.dispatch("a"); err != nil {
			t.Fatalf("dispatch: %v", err)
		}

		r.advance(validationJobExpiry - time.Millisecond)
		held := r.link.Admission("a", ModePoCValidate)
		r.advance(time.Millisecond)
		lifted := r.link.Admission("a", ModePoCValidate)

		if held.MaxConcurrent != 2 || lifted.MaxConcurrent != 8 {
			t.Fatalf("held = %+v, lifted = %+v; want cap 2 then 8", held, lifted)
		}
		if got := r.status("a").ValidationOutstanding; got != 0 {
			t.Fatalf("status still counts %d outstanding jobs", got)
		}
	})
}

// Test flow:
// 1. Dispatch a validation job whose request is held in flight, remove the node meanwhile, then let the request finish.
// 2. Re-add a node with the same id.
// 3. Assert the dispatch reports the removal and the new node starts with no outstanding job and no cap.
func TestDispatchRacingRemoveLeavesNoOrphanJob(t *testing.T) {
	withRig(t, func(r *rig) {
		gate := r.holdFirstAction("/pow/generate")
		r.scriptHealthy("a", true)
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.start()
		done := make(chan error, 1)
		go func() { done <- r.dispatch("a") }()
		<-gate.entered
		r.link.Remove("a")
		gate.open()

		dispatchErr := <-done
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.advance(time.Second)

		if dispatchErr == nil {
			t.Error("dispatch to a node removed meanwhile reported success")
		}
		if got := r.link.Admission("a", ModePoCValidate); got.MaxConcurrent != 8 || r.status("a").ValidationOutstanding != 0 {
			t.Fatalf("re-added node inherits the removed node's job: admission %+v outstanding %d", got, r.status("a").ValidationOutstanding)
		}
	})
}

// Test flow:
// 1. Start a capable validating node and assert it is a validation executor.
// 2. Make /health refuse the connection and report a server error from a real request.
// 3. Assert the node is no longer an executor while its health is Suspect, and is one again once /health answers.
func TestValidationIsNotDispatchedToANodeThatDoesNotAnswer(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", true)
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.start()
		r.advance(time.Second)
		if got := r.link.ValidationExecutors(testModel); len(got) != 1 {
			t.Fatalf("setup: executors %v, want the node", got)
		}

		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{Refuse: true})
		r.outcome("a", OutcomeServerError)
		r.advance(100 * time.Millisecond)
		if got := r.link.ValidationExecutors(testModel); len(got) != 0 || r.status("a").Health != HealthSuspect {
			t.Fatalf("executors %v, health %v; want none and Suspect", got, r.status("a").Health)
		}

		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{})
		r.advance(2 * time.Second)
		if got := r.link.ValidationExecutors(testModel); len(got) != 1 {
			t.Fatalf("executors %v after /health answered, want the node", got)
		}
	})
}
