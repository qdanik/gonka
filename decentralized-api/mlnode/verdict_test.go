package mlnode

import (
	"testing"
	"time"

	"decentralized-api/mlnode/client"
)

var servingEnv = conditions{VLLMExpected: true, ServesVLLM: true}

func controlProbe(ok bool, offset float64) observation {
	return observation{At: at(seconds(offset)), plane: planeControl, OK: ok, source: sourceProbe}
}

func servingProbeResult(ok bool, offset float64) observation {
	return observation{At: at(seconds(offset)), Started: at(seconds(offset)), plane: planeServing, OK: ok, source: sourceProbe, CountsAsError: !ok}
}

func trafficResult(kind OutcomeKind, offset float64) observation {
	return Outcome{At: at(seconds(offset)), Kind: kind}.observation()
}

func feed(v verdict, env conditions, observations ...observation) verdict {
	for _, obs := range observations {
		v = nextVerdict(v, obs, env)
	}
	return v
}

func healthyVerdict() verdict {
	return feed(verdict{}, servingEnv, controlProbe(true, 0), servingProbeResult(true, 0))
}

// Test flow:
// 1. Start from nothing and feed a successful control probe, then a successful serving probe.
// 2. Assert the node is Unknown after the first and OK after the second.
func TestUnknownLeavesOnControlAndServingEvidence(t *testing.T) {
	v := feed(verdict{}, servingEnv, controlProbe(true, 0))
	if v.Health != HealthUnknown {
		t.Fatalf("after control only: %v, want unknown", v.Health)
	}

	v = feed(v, servingEnv, servingProbeResult(true, 0))

	if v.Health != HealthOK {
		t.Fatalf("after control and serving: %v, want ok", v.Health)
	}
}

// Test flow:
// 1. Start Unknown, feed a good control probe and a failed serving probe (a vLLM that is dead after a dapi restart).
// 2. Assert the node leaves Unknown for Suspect, so a restart is possible later.
func TestUnknownNodeWithDeadServingPlaneBecomesSuspect(t *testing.T) {
	v := feed(verdict{}, servingEnv, controlProbe(true, 0), servingProbeResult(false, 0))

	if v.Health != HealthSuspect {
		t.Fatalf("health = %v, want suspect", v.Health)
	}
}

// Test flow:
// 1. Take a healthy node and feed one failed serving probe.
// 2. Assert Suspect with one counted error.
// 3. Feed good probes for 14 s, then one at 16 s, and assert Suspect until the error has left the window.
func TestOneServingMissGivesSuspectAndClearsAfterTheWindow(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, servingProbeResult(false, 1))
	if v.Health != HealthSuspect || v.RecentErrors(at(seconds(1))) != 1 {
		t.Fatalf("health = %v, errors = %d; want suspect, 1", v.Health, v.RecentErrors(at(seconds(1))))
	}

	v = feed(v, servingEnv, controlProbe(true, 8), servingProbeResult(true, 8), servingProbeResult(true, 15))
	if v.Health != HealthSuspect {
		t.Fatalf("at 15 s: %v, want suspect (error 14 s old)", v.Health)
	}
	v = feed(v, servingEnv, servingProbeResult(true, 16.5))

	if v.Health != HealthOK {
		t.Fatalf("at 16.5 s: %v, want ok", v.Health)
	}
}

// Test flow:
// 1. Take a healthy node and feed a request timeout and a 4xx from real traffic.
// 2. Assert nothing changed: still OK, no counted errors.
func TestTimeoutsAndClientErrorsDoNotCount(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, trafficResult(OutcomeTimeout, 1), trafficResult(OutcomeClientError, 2), trafficResult(OutcomeTimeout, 3))

	if v.Health != HealthOK || v.RecentErrors(at(seconds(3))) != 0 {
		t.Fatalf("health = %v, errors = %d; want ok, 0", v.Health, v.RecentErrors(at(seconds(3))))
	}
}

// Test flow:
// 1. Take a healthy node and feed three server errors at 0, 5 and 14 s.
// 2. Assert the third moves it to Restarting, and that the first two leave it Suspect.
func TestThreeCountedErrorsInUnderFifteenSecondsRestart(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeTransportError, 5))
	if v.Health != HealthSuspect {
		t.Fatalf("after two errors: %v, want suspect", v.Health)
	}

	v = feed(v, servingEnv, servingProbeResult(false, 14))

	if v.Health != HealthRestarting {
		t.Fatalf("after three errors: %v, want restarting", v.Health)
	}
}

// Test flow:
// 1. Take a healthy node and feed errors at 0, 5 and 16 s.
// 2. Assert the node is still Suspect: the first error left the window.
func TestThreeErrorsSpreadOverMoreThanTheWindowDoNotRestart(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 5), trafficResult(OutcomeServerError, 16))

	if v.Health != HealthSuspect {
		t.Fatalf("health = %v, want suspect", v.Health)
	}
}

// Test flow:
// 1. Take a healthy node and feed ten server errors within one second.
// 2. Assert they count once and the node is Suspect, not restarting.
func TestErrorsWithinOneSecondCountOnce(t *testing.T) {
	v := healthyVerdict()
	for i := 0; i < 10; i++ {
		v = feed(v, servingEnv, trafficResult(OutcomeServerError, float64(i)/10))
	}

	if v.Health != HealthSuspect || v.RecentErrors(at(seconds(0.9))) != 1 {
		t.Fatalf("health = %v, errors = %d; want suspect, 1", v.Health, v.RecentErrors(at(seconds(0.9))))
	}
}

// Test flow:
// 1. Take a healthy node and feed errors at 0 and 2 s, with successes between and after.
// 2. Feed a third error at 4 s.
// 3. Assert the successes did not clear the window: the node restarts.
func TestSuccessesDoNotClearTheErrorWindow(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv,
		trafficResult(OutcomeServerError, 0), trafficResult(OutcomeSuccess, 1), servingProbeResult(true, 1),
		trafficResult(OutcomeServerError, 2), trafficResult(OutcomeSuccess, 3), servingProbeResult(true, 3),
		servingProbeResult(false, 4))

	if v.Health != HealthRestarting {
		t.Fatalf("health = %v, want restarting", v.Health)
	}
}

// Test flow:
// 1. Take a healthy node, feed three server errors, once per hold reason and once with a desired mode that does not run vLLM.
// 2. Assert the node is Failing with exactly that hold, and not routable-for-restart.
func TestRestartRuleMetWithAHoldGivesFailing(t *testing.T) {
	cases := []struct {
		name string
		env  conditions
		want HoldReason
	}{
		{"backoff", conditions{VLLMExpected: true, ServesVLLM: true, Hold: HoldBackoff}, HoldBackoff},
		{"fleet cap", conditions{VLLMExpected: true, ServesVLLM: true, Hold: HoldFleetCap}, HoldFleetCap},
		{"validation", conditions{VLLMExpected: true, ServesVLLM: true, Hold: HoldValidation}, HoldValidation},
		{"desired mode without vLLM", conditions{ServesVLLM: false}, HoldNotServingMode},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := feed(healthyVerdict(), tc.env, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 3), servingProbeResult(false, 6))

			if v.Health != HealthFailing || v.Hold != tc.want {
				t.Fatalf("health = %v, hold = %v; want failing, %v", v.Health, v.Hold, tc.want)
			}
		})
	}
}

// Test flow:
// 1. Put a node into Failing with a validation hold.
// 2. tickVerdict with the hold gone while its errors are still in the window.
// 3. Assert the held restart now runs.
func TestHeldRestartRunsWhenTheHoldEnds(t *testing.T) {
	held := conditions{VLLMExpected: true, ServesVLLM: true, Hold: HoldValidation}
	v := feed(healthyVerdict(), held, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 3), servingProbeResult(false, 6))

	still := tickVerdict(v, at(seconds(8)), held)
	if still.Health != HealthFailing {
		t.Fatalf("while held: %v, want failing", still.Health)
	}
	released := tickVerdict(v, at(seconds(8)), servingEnv)

	if released.Health != HealthRestarting {
		t.Fatalf("after the hold ended: %v, want restarting", released.Health)
	}
}

// Test flow:
// 1. Put a node into Failing with a backoff hold.
// 2. Let the errors leave the window with good control and serving probes.
// 3. Assert the node heals to OK and no restart is pending.
func TestFailingNodeThatHealedDropsItsRestart(t *testing.T) {
	held := conditions{VLLMExpected: true, ServesVLLM: true, Hold: HoldBackoff}
	v := feed(healthyVerdict(), held, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 3), servingProbeResult(false, 6))

	v = feed(v, servingEnv, servingProbeResult(true, 22), controlProbe(true, 22))

	if v.Health != HealthOK || v.Hold != HoldNone {
		t.Fatalf("health = %v, hold = %v; want ok, none", v.Health, v.Hold)
	}
}

// Test flow:
// 1. Feed three control misses to a healthy node, then restart-worthy serving errors.
// 2. Assert it is Down after the third miss and that serving errors never restart a Down node.
// 3. Feed one control success, then a second.
// 4. Assert one success keeps it Down and two move it to Unknown.
func TestThreeControlMissesGiveDownNeverRestartingAndTwoSuccessesLeaveIt(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, controlProbe(false, 1), controlProbe(false, 2))
	if v.Health != HealthSuspect {
		t.Fatalf("after two misses: %v, want suspect", v.Health)
	}
	v = feed(v, servingEnv, controlProbe(false, 3))
	if v.Health != HealthDown {
		t.Fatalf("after three misses: %v, want down", v.Health)
	}
	v = feed(v, servingEnv, trafficResult(OutcomeServerError, 4), trafficResult(OutcomeServerError, 6), trafficResult(OutcomeServerError, 8))
	if v.Health != HealthDown {
		t.Fatalf("serving errors moved a down node to %v", v.Health)
	}

	v = feed(v, servingEnv, controlProbe(true, 9))
	if v.Health != HealthDown {
		t.Fatalf("after one success: %v, want down", v.Health)
	}
	v = feed(v, servingEnv, controlProbe(true, 10))

	if v.Health != HealthUnknown {
		t.Fatalf("after two successes: %v, want unknown", v.Health)
	}
}

// Test flow:
// 1. Take a healthy node and feed three control misses spread over the error window, with serving errors as well.
// 2. Assert control misses do not count toward the restart rule: a single control miss gives Suspect with no counted error.
func TestControlMissIsSuspectButNotACountedError(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, controlProbe(false, 1))

	if v.Health != HealthSuspect || v.RecentErrors(at(seconds(1))) != 0 {
		t.Fatalf("health = %v, errors = %d; want suspect, 0", v.Health, v.RecentErrors(at(seconds(1))))
	}
}

// Test flow:
// 1. Replay the incident: a serving probe misses its 5 s deadline while the control plane answers, then the next probe succeeds.
// 2. Assert the node never leaves Suspect for a restart and is OK again after the error window.
func TestSingleServingProbeMissNeverGoesPastSuspect(t *testing.T) {
	v := healthyVerdict()
	var worst Health
	steps := []observation{
		servingProbeResult(false, 5), controlProbe(true, 5),
		servingProbeResult(true, 7), controlProbe(true, 7),
		servingProbeResult(true, 9), servingProbeResult(true, 21),
	}
	for _, obs := range steps {
		v = feed(v, servingEnv, obs)
		worst = max(worst, v.Health)
	}

	if worst != HealthSuspect || v.Health != HealthOK {
		t.Fatalf("worst = %v, final = %v; want suspect, ok", worst, v.Health)
	}
}

// Test flow:
// 1. Drive a node to Restarting and feed serving failures while the restart runs.
// 2. Finish the restart successfully and feed a good serving probe.
// 3. Assert the failures during the restart were ignored and the node is OK with a cleared window.
func TestRestartingThenServingOKClearsTheWindow(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 3), servingProbeResult(false, 6))
	if v.Health != HealthRestarting {
		t.Fatalf("setup: %v, want restarting", v.Health)
	}

	v = feed(v, servingEnv, servingProbeResult(false, 7), servingProbeResult(false, 9))
	v = restartSucceeded(v, at(seconds(10)))
	if v.Health != HealthRestarting {
		t.Fatalf("restart finished but unconfirmed: %v, want restarting", v.Health)
	}
	v = feed(v, servingEnv, servingProbeResult(true, 11))

	if v.Health != HealthOK || v.RecentErrors(at(seconds(11))) != 0 {
		t.Fatalf("health = %v, errors = %d; want ok, 0", v.Health, v.RecentErrors(at(seconds(11))))
	}
}

// Test flow:
// 1. Drive a node to Restarting and report the restart as failed.
// 2. Assert the node is Failing with a backoff hold and the reason is kept.
func TestFailedRestartLeavesTheNodeFailingUnderBackoff(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 3), servingProbeResult(false, 6))

	v = restartFailed(v, at(seconds(7)), "inference up timed out")

	if v.Health != HealthFailing || v.Hold != HoldBackoff || v.Reason != "inference up timed out" {
		t.Fatalf("health = %v, hold = %v, reason = %q", v.Health, v.Hold, v.Reason)
	}
}

// Test flow:
// 1. Fail a restart, then report the ML node as not serving vLLM (stopped) while the node still should run it.
// 2. Let the errors leave the window and tick with the backoff still held, then with the backoff over.
// 3. Assert the node stays Failing under its hold, and only a new restart takes it out of Failing.
func TestNodeThatShouldServeButDoesNotStaysFailingUntilRestarted(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 3), servingProbeResult(false, 6))
	v = restartFailed(v, at(seconds(7)), "inference up failed")
	stopped := conditions{VLLMExpected: true, Hold: HoldBackoff}

	held := tickVerdict(v, at(seconds(30)), stopped)
	stopped.Hold = HoldNone
	retried := tickVerdict(v, at(seconds(70)), stopped)

	if held.Health != HealthFailing || held.Hold != HoldBackoff {
		t.Fatalf("while held: health = %v, hold = %v; want failing, backoff", held.Health, held.Hold)
	}
	if retried.Health != HealthRestarting {
		t.Fatalf("after the backoff: %v, want restarting", retried.Health)
	}
}

// Test flow:
// 1. Feed a successful restart outcome to a node that is not restarting.
// 2. Assert the verdict is unchanged.
func TestRestartFinishedIgnoredOutsideRestarting(t *testing.T) {
	v := healthyVerdict()

	if got := restartFailed(v, at(time.Second), "late"); got.Health != HealthOK {
		t.Fatalf("health = %v, want ok", got.Health)
	}
}

// Test flow:
// 1. Drive a node to Restarting and report the restart as finished, with no serving probe succeeding afterwards.
// 2. tickVerdict just before and at the confirm timeout.
// 3. Assert the node stays Restarting until the timeout and then falls to Failing under backoff.
func TestRestartWithoutAHealthyProbeTimesOut(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 3), servingProbeResult(false, 6))
	v = restartSucceeded(v, at(seconds(10)))

	if got := tickVerdict(v, at(seconds(10)+restartConfirmTimeout-time.Millisecond), servingEnv); got.Health != HealthRestarting {
		t.Fatalf("before the timeout: %v, want restarting", got.Health)
	}
	got := tickVerdict(v, at(seconds(10)+restartConfirmTimeout), servingEnv)

	if got.Health != HealthFailing || got.Hold != HoldBackoff {
		t.Fatalf("at the timeout: %v, hold %v; want failing, backoff", got.Health, got.Hold)
	}
}

// Test flow:
// 1. Drive a node to Restarting with its restart not started, and cancel the restart because vLLM is no longer wanted.
// 2. Assert the node is Failing with the not-serving hold; a restart that already finished is left alone.
func TestRestartCancelledTakesAPendingRestartOutOfRestarting(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 3), servingProbeResult(false, 6))

	cancelled := restartCancelled(v, at(seconds(7)))
	finished := restartCancelled(restartSucceeded(v, at(seconds(7))), at(seconds(8)))

	if cancelled.Health != HealthFailing || cancelled.Hold != HoldNotServingMode {
		t.Fatalf("cancelled: %v, hold %v", cancelled.Health, cancelled.Hold)
	}
	if finished.Health != HealthRestarting {
		t.Fatalf("finished restart: %v, want restarting", finished.Health)
	}
}

// Test flow:
// 1. Finish a restart at 10 s, then feed a successful serving probe that was sent at 9 s and answered after the finish.
// 2. Assert it does not confirm the restart; a probe sent after the finish does.
func TestServingProbeSentBeforeTheRestartFinishedDoesNotConfirmIt(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 3), servingProbeResult(false, 6))
	v = restartSucceeded(v, at(seconds(10)))
	stale := servingProbeResult(true, 10.5)
	stale.Started = at(seconds(9))

	v = feed(v, servingEnv, stale)
	if v.Health != HealthRestarting {
		t.Fatalf("stale probe confirmed the restart: %v", v.Health)
	}
	v = feed(v, servingEnv, servingProbeResult(true, 11))

	if v.Health != HealthOK {
		t.Fatalf("fresh probe: %v, want ok", v.Health)
	}
}

// Test flow:
// 1. Finish a restart, then feed a successful serving probe while the ML node reports vLLM stopped.
// 2. Assert it does not confirm the restart, neither then nor once vLLM is reported running; a new serving probe does.
func TestServingProbeOfAStoppedVLLMDoesNotConfirmTheRestart(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 3), servingProbeResult(false, 6))
	v = restartSucceeded(v, at(seconds(10)))
	stopped := conditions{VLLMExpected: true, VLLMStopped: true}

	v = feed(v, stopped, servingProbeResult(true, 11))
	if v.Health != HealthRestarting {
		t.Fatalf("probe while stopped confirmed the restart: %v", v.Health)
	}
	v = feed(v, servingEnv, controlProbe(true, 12))
	if v.Health != HealthRestarting {
		t.Fatalf("the discarded probe confirmed the restart later: %v", v.Health)
	}
	v = feed(v, servingEnv, servingProbeResult(true, 13))

	if v.Health != HealthOK {
		t.Fatalf("new probe: %v, want ok", v.Health)
	}
}

// Test flow:
// 1. Fail a restart, lose the control plane until the node is Down, then bring it back with vLLM stopped and the backoff still held.
// 2. Assert the node goes back to Failing under the backoff instead of OK, and restarts once the backoff ends.
func TestOwedRestartSurvivesDown(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 3), servingProbeResult(false, 6))
	v = restartFailed(v, at(seconds(7)), "inference up failed")
	stopped := conditions{VLLMExpected: true, Hold: HoldBackoff}
	v = feed(v, stopped, controlProbe(false, 8), controlProbe(false, 9), controlProbe(false, 10))
	if v.Health != HealthDown {
		t.Fatalf("setup: health %v, want down", v.Health)
	}

	v = feed(v, stopped, controlProbe(true, 20), controlProbe(true, 21), controlProbe(true, 22))
	held := v
	stopped.Hold = HoldNone
	retried := tickVerdict(v, at(seconds(70)), stopped)

	if held.Health != HealthFailing || held.Hold != HoldBackoff {
		t.Fatalf("back from down: health %v, hold %v; want failing, backoff", held.Health, held.Hold)
	}
	if retried.Health != HealthRestarting {
		t.Fatalf("after the backoff: %v, want restarting", retried.Health)
	}
}

// Test flow:
// 1. Fail a restart, then show a control success while vLLM is observed running but no serving probe has answered yet.
// 2. Assert the node stays Failing; a healthy serving probe then returns it to OK.
func TestFailingNodeWithAnOwedRestartWaitsForAHealthyServingProbe(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, trafficResult(OutcomeServerError, 0), trafficResult(OutcomeServerError, 3), servingProbeResult(false, 6))
	v = restartFailed(v, at(seconds(7)), "inference up failed")
	held := conditions{VLLMExpected: true, ServesVLLM: true, Hold: HoldBackoff}

	v = feed(v, held, controlProbe(true, 30))
	if v.Health != HealthFailing {
		t.Fatalf("without a serving probe: %v, want failing", v.Health)
	}
	v = feed(v, held, servingProbeResult(true, 31))

	if v.Health != HealthOK {
		t.Fatalf("after a healthy serving probe: %v, want ok", v.Health)
	}
}

// Test flow:
// 1. Lose vLLM on a healthy node while its restart is held by the backoff, then show a control success and a state with vLLM running again.
// 2. Assert the node stays Failing until a healthy serving probe arrives, and that the loss leaves a failing or restarting node as it was.
func TestLostVLLMOwesARestartUntilAFreshServingProbe(t *testing.T) {
	held := conditions{VLLMExpected: true, Hold: HoldBackoff}
	v := feed(vllmLost(healthyVerdict()), held, controlProbe(true, 30))
	if v.Health != HealthFailing || v.Hold != HoldBackoff {
		t.Fatalf("after the loss under backoff: %v hold %v, want failing under backoff", v.Health, v.Hold)
	}

	back := feed(v, servingEnv, controlProbe(true, 31))
	if back.Health != HealthFailing {
		t.Fatalf("vLLM back without a serving probe: %v, want failing", back.Health)
	}
	back = feed(back, servingEnv, servingProbeResult(true, 32))
	if back.Health != HealthOK {
		t.Fatalf("after a healthy serving probe: %v, want ok", back.Health)
	}

	for _, health := range []Health{HealthFailing, HealthRestarting, HealthDown, HealthUnknown} {
		if vllmLost(verdict{Health: health}).restartOwed {
			t.Errorf("loss owed a restart on a %v verdict", health)
		}
	}
}

func unansweredProbe(offset float64, unavailable bool) observation {
	obs := servingProbeResult(false, offset)
	obs.Unavailable = unavailable
	return obs
}

// Test flow:
// 1. Take a healthy node and feed a serving probe that got no answer, then a state answer reporting the vLLM backends unhealthy.
// 2. Assert the flag survives the second failed observation and a successful probe clears it.
// 3. Feed a failed probe that did answer and assert it does not set the flag.
func TestUnansweredServingProbeFlagLastsUntilAProbeSucceeds(t *testing.T) {
	v := feed(healthyVerdict(), servingEnv, unansweredProbe(1, true))
	if !v.ServingUnanswered() {
		t.Fatalf("flag not set after a probe with no answer")
	}

	unhealthy, _ := inferenceUnhealthyObservation(observation{At: at(seconds(2)), State: &client.State{InferenceHealthy: new(bool)}})
	v = feed(v, servingEnv, unhealthy)
	if !v.ServingUnanswered() {
		t.Fatalf("flag cleared by a failed observation that is not a probe with no answer")
	}

	v = feed(v, servingEnv, servingProbeResult(true, 4))
	if v.ServingUnanswered() {
		t.Fatalf("flag still set after a successful serving probe")
	}
	if v = feed(v, servingEnv, unansweredProbe(20, false)); v.ServingUnanswered() {
		t.Fatalf("a failed probe that did answer set the flag")
	}
}

// Test flow:
// 1. Feed the same observations to two healthy verdicts, one whose failed serving probes got no answer and one whose probes answered with a failure.
// 2. Assert health, counted errors and the restart debt are equal at every step, so the flag never changes the restart rule.
func TestUnansweredFlagDoesNotChangeTheRestartRule(t *testing.T) {
	unanswered, answered := healthyVerdict(), healthyVerdict()
	for _, offset := range []float64{1, 5, 9} {
		unanswered = feed(unanswered, servingEnv, controlProbe(true, offset), unansweredProbe(offset, true))
		answered = feed(answered, servingEnv, controlProbe(true, offset), unansweredProbe(offset, false))

		now := at(seconds(offset))
		if unanswered.Health != answered.Health || unanswered.RecentErrors(now) != answered.RecentErrors(now) || unanswered.restartOwed != answered.restartOwed {
			t.Fatalf("at %v s: health %v/%v, errors %d/%d, owed %v/%v; want equal", offset, unanswered.Health, answered.Health, unanswered.RecentErrors(now), answered.RecentErrors(now), unanswered.restartOwed, answered.restartOwed)
		}
	}
	if unanswered.Health != HealthRestarting {
		t.Fatalf("health %v after three failed probes, want restarting", unanswered.Health)
	}
}
