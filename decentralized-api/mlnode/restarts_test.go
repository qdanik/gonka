package mlnode

import (
	"fmt"
	"testing"
	"time"
)

// Test flow:
// 1. Ask for the cap of fleets of several sizes.
// 2. Assert it is a quarter of the fleet, rounded down, and at least one.
func TestRestartCapIsAQuarterOfTheFleetAtLeastOne(t *testing.T) {
	cases := map[int]int{0: 1, 1: 1, 3: 1, 4: 1, 7: 1, 8: 2, 12: 3, 100: 25}
	for fleet, want := range cases {
		if got := restartCap(fleet); got != want {
			t.Errorf("restartCap(%d) = %d, want %d", fleet, got, want)
		}
	}
}

// Test flow:
// 1. Ask for the backoff after 1 to 7 consecutive restarts.
// 2. Assert it doubles from one minute and stops at fifteen.
func TestBackoffDoublesUpToTheMaximum(t *testing.T) {
	want := []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 15 * time.Minute, 15 * time.Minute, 15 * time.Minute}
	for i, expected := range want {
		if got := backoffAfter(i + 1); got != expected {
			t.Errorf("backoffAfter(%d) = %s, want %s", i+1, got, expected)
		}
	}
}

// Test flow:
// 1. Restart one node, finish, and ask again before and after the first backoff.
// 2. Restart it again; the next backoff is doubled.
// 3. Assert the hold is backoff until the doubled wait has passed.
func TestRestartsBackOffPerNode(t *testing.T) {
	restarts := newRestartTracker()
	const fleet = 4
	if hold := restarts.Begin("a", at(0), fleet); hold != HoldNone {
		t.Fatalf("first restart held: %v", hold)
	}
	restarts.Finish("a", at(0))

	if hold := restarts.Hold("a", at(seconds(59)), fleet); hold != HoldBackoff {
		t.Fatalf("hold at 59 s = %v, want backoff", hold)
	}
	if hold := restarts.Hold("b", at(seconds(59)), fleet); hold != HoldNone {
		t.Fatalf("another node held: %v", hold)
	}
	if hold := restarts.Begin("a", at(time.Minute), fleet); hold != HoldNone {
		t.Fatalf("second restart held: %v", hold)
	}
	restarts.Finish("a", at(time.Minute))
	if hold := restarts.Hold("a", at(time.Minute+seconds(119)), fleet); hold != HoldBackoff {
		t.Fatalf("hold 119 s after second restart = %v, want backoff", hold)
	}
	if hold := restarts.Hold("a", at(3*time.Minute), fleet); hold != HoldNone {
		t.Fatalf("hold after the doubled wait = %v, want none", hold)
	}
}

// Test flow:
// 1. Restart a node five times in a row so its backoff reaches the maximum.
// 2. Reset the node, which the link does after thirty minutes of health, then restart it again.
// 3. Assert the next backoff is back at one minute.
func TestRestartBackoffStartsOverAfterReset(t *testing.T) {
	restarts := newRestartTracker()
	now := at(0)
	for i := 0; i < 5; i++ {
		if hold := restarts.Begin("a", now, 1); hold != HoldNone {
			t.Fatalf("restart %d held: %v", i, hold)
		}
		restarts.Finish("a", now)
		now = now.Add(restartBackoffMax)
	}
	restarts.Reset("a")

	if hold := restarts.Begin("a", now, 1); hold != HoldNone {
		t.Fatalf("restart after the reset held: %v", hold)
	}
	restarts.Finish("a", now)

	if hold := restarts.Hold("a", now.Add(restartBackoffBase), 1); hold != HoldNone {
		t.Fatalf("backoff after reset = %v at one minute, want none", hold)
	}
}

// Test flow:
// 1. Begin a restart of a node whose backoff already doubled, and Reset the node while the restart is in flight.
// 2. Finish the restart and assert the backoff is the doubled two minutes: a Reset does not touch a restart in flight.
func TestRestartResetKeepsARestartInFlight(t *testing.T) {
	restarts := newRestartTracker()
	now := at(0)
	restarts.Begin("a", now, 1)
	restarts.Finish("a", now)
	now = now.Add(restartBackoffBase)
	restarts.Begin("a", now, 1)

	restarts.Reset("a")
	restarts.Finish("a", now)

	if hold := restarts.Hold("a", now.Add(restartBackoffBase), 1); hold != HoldBackoff {
		t.Fatalf("hold after one minute = %v, want backoff", hold)
	}
}

// Test flow:
// 1. Restart a node, then let thirty minutes pass without a Reset and restart it again.
// 2. Assert the backoff doubled to two minutes: time alone does not start it over.
func TestRestartBackoffKeepsDoublingWithoutReset(t *testing.T) {
	restarts := newRestartTracker()
	now := at(0)
	restarts.Begin("a", now, 1)
	restarts.Finish("a", now)
	now = now.Add(restartBackoffReset)
	restarts.Begin("a", now, 1)
	restarts.Finish("a", now)

	if hold := restarts.Hold("a", now.Add(restartBackoffBase), 1); hold != HoldBackoff {
		t.Fatalf("hold after one minute = %v, want backoff", hold)
	}
	if hold := restarts.Hold("a", now.Add(2*restartBackoffBase), 1); hold != HoldNone {
		t.Fatalf("hold after two minutes = %v, want none", hold)
	}
}

// Test flow:
// 1. Eight nodes of a fleet of eight all try to start a restart.
// 2. Assert exactly two get a slot and six are held by the fleet cap.
// 3. Finish one restart and assert a held node can now begin.
func TestRestartsCapParallelRestartsAtAQuarterOfTheFleet(t *testing.T) {
	restarts := newRestartTracker()
	const fleet = 8
	started := 0
	for i := 0; i < fleet; i++ {
		switch hold := restarts.Begin(NodeID(fmt.Sprintf("node-%d", i)), at(0), fleet); hold {
		case HoldNone:
			started++
		case HoldFleetCap:
		default:
			t.Fatalf("unexpected hold %v", hold)
		}
	}
	if started != 2 {
		t.Fatalf("%d restarts started, want 2", started)
	}

	restarts.Finish("node-0", at(0))

	if hold := restarts.Begin("node-7", at(0), fleet); hold != HoldNone {
		t.Fatalf("node-7 still held after a slot freed: %v", hold)
	}
}

// Test flow:
// 1. Claim a slot and abandon it before the restart ran.
// 2. Assert the node has no backoff and can begin again at once.
func TestAbandonedRestartLeavesNoBackoff(t *testing.T) {
	restarts := newRestartTracker()
	restarts.Begin("a", at(0), 4)

	restarts.Abandon("a")

	if hold := restarts.Begin("a", at(0), 4); hold != HoldNone {
		t.Fatalf("hold after abandon = %v, want none", hold)
	}
	restarts.Finish("a", at(0))
	if hold := restarts.Hold("a", at(seconds(59)), 4); hold != HoldBackoff {
		t.Fatalf("backoff after one restart = %v, want one minute of backoff", hold)
	}
}

// Test flow:
// 1. Claim a slot for a node and ask to begin again before the first restart finished.
// 2. Assert the second claim is refused, so one restart can never be confirmed by another's slot.
func TestRestartsRefuseASecondClaimWhileOneIsInFlight(t *testing.T) {
	restarts := newRestartTracker()
	restarts.Begin("a", at(0), 8)

	if hold := restarts.Begin("a", at(seconds(1)), 8); hold == HoldNone {
		t.Fatal("a second claim for a node with a restart in flight was granted")
	}
}

// Test flow:
// 1. Begin and interrupt a restart, then begin and interrupt a second and a third.
// 2. Assert the first is retried at once, the second waits one minute and the third two.
// 3. Assert each interruption freed the slot, so a restart of another node is not held by the fleet cap.
func TestInterruptedRestartsBackOffOneStepLate(t *testing.T) {
	restarts := newRestartTracker()
	const fleet = 4
	waits := []time.Duration{0, time.Minute, 2 * time.Minute}
	now := at(0)
	for i, wait := range waits {
		if hold := restarts.Begin("a", now, fleet); hold != HoldNone {
			t.Fatalf("restart %d held: %v", i+1, hold)
		}
		restarts.Interrupted("a", now)
		if hold := restarts.Hold("b", now, 1); hold != HoldNone {
			t.Fatalf("slot of restart %d not released: %v", i+1, hold)
		}
		if wait > 0 {
			if hold := restarts.Hold("a", now.Add(wait-time.Second), fleet); hold != HoldBackoff {
				t.Fatalf("hold %s after interrupted restart %d = %v, want backoff", wait-time.Second, i+1, hold)
			}
		}
		now = now.Add(wait)
		if hold := restarts.Hold("a", now, fleet); hold != HoldNone {
			t.Fatalf("hold after the wait of interrupted restart %d = %v, want none", i+1, hold)
		}
	}
}

// Test flow:
// 1. Begin and finish restarts of one node one after another, each at the moment its backoff ends.
// 2. Assert the fleet cap holds another node while each one runs.
// 3. Assert the waits double from one minute up to the maximum of fifteen.
func TestFinishedRestartsBackOffUpToTheMaximumUnderTheFleetCap(t *testing.T) {
	restarts := newRestartTracker()
	const fleet = 4
	waits := []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 15 * time.Minute, 15 * time.Minute}
	now := at(0)
	for i, wait := range waits {
		if hold := restarts.Begin("a", now, fleet); hold != HoldNone {
			t.Fatalf("restart %d held: %v", i+1, hold)
		}
		if hold := restarts.Begin("b", now, fleet); hold != HoldFleetCap {
			t.Fatalf("second node during restart %d = %v, want the fleet cap", i+1, hold)
		}
		restarts.Finish("a", now)
		if hold := restarts.Hold("a", now.Add(wait-time.Second), fleet); hold != HoldBackoff {
			t.Fatalf("hold %s after restart %d = %v, want backoff", wait-time.Second, i+1, hold)
		}
		now = now.Add(wait)
		if hold := restarts.Hold("a", now, fleet); hold != HoldNone {
			t.Fatalf("hold %s after restart %d = %v, want none", wait, i+1, hold)
		}
	}
}

// Test flow:
// 1. Begin a restart and report its stop unanswered, as many times as the quick retries allow and twice more.
// 2. Assert each quick retry is due after the retry delay, and the two beyond them after one and two minutes.
// 3. Finish a restart and assert it waits one minute, because none of the unanswered stops counted.
func TestUnansweredStopsAreRetriedQuicklyThenBackOff(t *testing.T) {
	restarts := newRestartTracker()
	const fleet = 4
	now := at(0)
	expectWait := func(wait time.Duration, what string) {
		t.Helper()
		if hold := restarts.Hold("a", now.Add(wait-time.Second), fleet); hold != HoldBackoff {
			t.Fatalf("hold %s after %s = %v, want backoff", wait-time.Second, what, hold)
		}
		now = now.Add(wait)
		if hold := restarts.Begin("a", now, fleet); hold != HoldNone {
			t.Fatalf("restart %s after %s held: %v", wait, what, hold)
		}
	}
	restarts.Begin("a", now, fleet)
	for i := 1; i <= restartStopRetries; i++ {
		restarts.StopUnanswered("a", now)
		expectWait(restartStopRetryDelay, fmt.Sprintf("unanswered stop %d", i))
	}
	restarts.StopUnanswered("a", now)
	expectWait(time.Minute, "the first stop beyond the quick retries")
	restarts.StopUnanswered("a", now)
	expectWait(2*time.Minute, "the second stop beyond the quick retries")

	restarts.Finish("a", now)

	expectWait(time.Minute, "the finished restart")
}

// Test flow:
// 1. Finish two restarts, then begin and interrupt a third.
// 2. Assert it is retried at once although the node already has a backoff history.
// 3. Finish that retry and assert it waits four minutes, the third step, as if the interrupted one never ran.
func TestInterruptedRestartDoesNotCountAgainstEarlierRestarts(t *testing.T) {
	restarts := newRestartTracker()
	const fleet = 4
	now := at(0)
	for i := 0; i < 2; i++ {
		restarts.Begin("a", now, fleet)
		restarts.Finish("a", now)
		now = now.Add(restartBackoffMax)
	}
	restarts.Begin("a", now, fleet)
	restarts.Interrupted("a", now)
	if hold := restarts.Begin("a", now, fleet); hold != HoldNone {
		t.Fatalf("retry of the interrupted restart held: %v", hold)
	}

	restarts.Finish("a", now)

	if hold := restarts.Hold("a", now.Add(4*time.Minute-time.Second), fleet); hold != HoldBackoff {
		t.Fatalf("hold just under four minutes after the retry = %v, want backoff", hold)
	}
	if hold := restarts.Hold("a", now.Add(4*time.Minute), fleet); hold != HoldNone {
		t.Fatalf("hold four minutes after the retry = %v, want none", hold)
	}
}
