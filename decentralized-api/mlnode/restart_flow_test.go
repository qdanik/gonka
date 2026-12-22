package mlnode

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"decentralized-api/mlnode/client"
	"decentralized-api/mlnode/mlnodetest"
)

const (
	stateStopped        = `{"state":"STOPPED","version":"v1"}`
	suspectErrorSpacing = 10 * time.Second
)

func (r *rig) stops(name string) int {
	return r.requests(http.MethodPost, controlURL(name)+"/api/v1/stop")
}

func (r *rig) triggerRestart(name string) {
	health := servingURL(name) + "/health"
	r.script(http.MethodGet, health, mlnodetest.Reply{})
	for i := 0; i < errorsToRestart; i++ {
		if i == errorsToRestart-1 {
			r.script(http.MethodGet, health, mlnodetest.Reply{Status: http.StatusServiceUnavailable})
		}
		r.outcome(name, OutcomeServerError)
		r.advance(3 * time.Second)
	}
	r.script(http.MethodGet, health, mlnodetest.Reply{})
}

// Test flow:
// 1. Start an inference node whose inference up fails, trigger a restart, and report the ML node as stopped as it is after a stop without an up.
// 2. Assert 20 s later the node is still Failing and the chain status is FAILED, and 45 s later no second stop or up started.
// 3. Run until the backoff of one minute ends and assert the second restart runs; assert the next one waits two minutes.
func TestFailedRestartStaysFailingUnderBackoffAndRetriesThroughIt(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/up", mlnodetest.Reply{Status: http.StatusInternalServerError})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.triggerRestart("a")
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
		stop := controlURL("a") + "/api/v1/stop"
		up := controlURL("a") + "/api/v1/inference/up"
		if r.requests(http.MethodPost, stop) != 1 || r.requests(http.MethodPost, up) != 1 {
			t.Fatalf("first restart: stops %d ups %d, want 1 and 1", r.requests(http.MethodPost, stop), r.requests(http.MethodPost, up))
		}

		r.advance(20 * time.Second)
		mid := r.status("a")
		r.advance(25 * time.Second)

		if mid.Health != HealthFailing || mid.HardwareStatus().String() != "FAILED" {
			t.Errorf("20 s after the failed restart: health %v, chain status %v; want failing, FAILED", mid.Health, mid.HardwareStatus())
		}
		if stops, ups := r.requests(http.MethodPost, stop), r.requests(http.MethodPost, up); stops != 1 || ups != 1 {
			t.Errorf("redeploy inside the backoff: stops %d ups %d, want 1 and 1", stops, ups)
		}

		r.advance(30 * time.Second)
		if stops := r.requests(http.MethodPost, stop); stops != 2 {
			t.Fatalf("after the backoff: stops %d, want the second restart", stops)
		}
		r.advance(100 * time.Second)
		if stops := r.requests(http.MethodPost, stop); stops != 2 {
			t.Fatalf("the second backoff was shorter than two minutes: stops %d", stops)
		}
		r.advance(40 * time.Second)
		if stops := r.requests(http.MethodPost, stop); stops != 3 {
			t.Fatalf("after two minutes: stops %d, want the third restart", stops)
		}
	})
}

// failFirstAction rebuilds the link so that the first POST to path of node a gets reply from a broken ML node, which it returns; every other request goes to the rig's fake.
func (r *rig) failFirstAction(path string, reply mlnodetest.Reply) *mlnodetest.Fake {
	broken := mlnodetest.New()
	broken.Script(http.MethodPost, controlURL("a")+path, reply)
	base := r.fake.Transports()
	failing := &failFirst{inner: base.Action.Transport, broken: broken, suffix: path}
	link, err := New(DefaultConfig(), Deps{Transports: &client.Transports{Probe: base.Probe, Action: &http.Client{Transport: failing}, Stream: base.Stream}})
	if err != nil {
		r.t.Fatalf("New: %v", err)
	}
	r.link = link
	return broken
}

type failFirst struct {
	inner  http.RoundTripper
	broken http.RoundTripper
	suffix string
	failed atomic.Bool
}

func (f *failFirst) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, f.suffix) && f.failed.CompareAndSwap(false, true) {
		return f.broken.RoundTrip(req)
	}
	return f.inner.RoundTrip(req)
}

// Test flow:
// 1. Start an inference node, trigger a restart and answer its first inference up with 502 as the ML node's proxy does while the ML node restarts the app itself.
// 2. Let the ML node answer the next inference up, and run 10 s.
// 3. Assert the node was restarted a second time at once, without waiting a backoff.
func TestRestartThatMeetsTheMLNodesOwnRestartIsRetriedWithoutBackoff(t *testing.T) {
	withRig(t, func(r *rig) {
		stop, up := controlURL("a")+"/api/v1/stop", controlURL("a")+"/api/v1/inference/up"
		r.scriptHealthy("a", false)
		broken := r.failFirstAction("/api/v1/inference/up", mlnodetest.Reply{Status: http.StatusBadGateway})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.triggerRestart("a")
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})

		r.advance(10 * time.Second)

		if stops, ups := r.requests(http.MethodPost, stop), r.requests(http.MethodPost, up)+broken.Count(http.MethodPost, up); stops != 2 || ups != 2 {
			t.Errorf("10 s after a 502 from inference up: stops %d ups %d, want the second restart already run (2 and 2)", stops, ups)
		}
	})
}

// Test flow:
// 1. Start an inference node, trigger a restart and refuse the connection of its first stop as the ML node does while its container restarts.
// 2. Let the ML node answer the next stop, and run 10 s.
// 3. Assert the node was restarted a second time at once, without waiting a backoff.
func TestRestartThatFindsTheMLNodeDownIsRetriedWithoutBackoff(t *testing.T) {
	withRig(t, func(r *rig) {
		stop, up := controlURL("a")+"/api/v1/stop", controlURL("a")+"/api/v1/inference/up"
		r.scriptHealthy("a", false)
		broken := r.failFirstAction("/api/v1/stop", mlnodetest.Reply{Refuse: true})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.triggerRestart("a")
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})

		r.advance(10 * time.Second)

		if stops, ups := r.requests(http.MethodPost, stop)+broken.Count(http.MethodPost, stop), r.requests(http.MethodPost, up); stops != 2 || ups != 1 {
			t.Errorf("10 s after a refused stop: stops %d ups %d, want the second restart already run (2 and 1)", stops, ups)
		}
	})
}

// Test flow:
// 1. Start an inference node whose ML node refuses every inference up, as one whose app dies each time, and trigger a restart.
// 2. Assert the second restart runs at once, the third not inside one minute and the fourth not inside two more.
// 3. Run past each wait and assert the next restart then runs.
func TestRestartsThatKeepMeetingAnUnavailableMLNodeStillBackOff(t *testing.T) {
	withRig(t, func(r *rig) {
		stop := controlURL("a") + "/api/v1/stop"
		r.scriptHealthy("a", false)
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/up", mlnodetest.Reply{Refuse: true})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.triggerRestart("a")
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})

		r.advance(10 * time.Second)
		if stops := r.requests(http.MethodPost, stop); stops != 2 {
			t.Fatalf("second restart: stops %d, want 2 right after the first", stops)
		}
		r.advance(45 * time.Second)
		if stops := r.requests(http.MethodPost, stop); stops != 2 {
			t.Fatalf("third restart inside the one minute backoff: stops %d", stops)
		}
		r.advance(15 * time.Second)
		if stops := r.requests(http.MethodPost, stop); stops != 3 {
			t.Fatalf("after one minute: stops %d, want the third restart", stops)
		}
		r.advance(100 * time.Second)
		if stops := r.requests(http.MethodPost, stop); stops != 3 {
			t.Fatalf("fourth restart inside the two minute backoff: stops %d", stops)
		}
		r.advance(25 * time.Second)
		if stops := r.requests(http.MethodPost, stop); stops != 4 {
			t.Fatalf("after two more minutes: stops %d, want the fourth restart", stops)
		}
	})
}

// advanceUntil runs the clock a second at a time until done reports true, and fails once limit has passed without it.
func (r *rig) advanceUntil(limit time.Duration, what string, done func() bool) {
	r.t.Helper()
	for waited := time.Duration(0); !done(); waited += time.Second {
		if waited >= limit {
			r.t.Fatalf("no %s within %s", what, limit)
		}
		r.advance(time.Second)
	}
}

// restartThroughBoot triggers a restart of node a whose ML node answers the first refusals stops with 502, as a booting container does, and then takes the restart.
func (r *rig) restartThroughBoot(refusals int, limit time.Duration) {
	r.t.Helper()
	stop, up := controlURL("a")+"/api/v1/stop", controlURL("a")+"/api/v1/inference/up"
	stops, ups := r.requests(http.MethodPost, stop), r.requests(http.MethodPost, up)
	r.script(http.MethodPost, stop, mlnodetest.Reply{Status: http.StatusBadGateway})
	r.triggerRestart("a")
	r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
	r.advanceUntil(limit, "refused stops", func() bool { return r.requests(http.MethodPost, stop) >= stops+refusals })
	r.script(http.MethodPost, stop, mlnodetest.Reply{})
	r.advanceUntil(limit, "restart after the ML node answers", func() bool { return r.requests(http.MethodPost, up) > ups })
}

// Test flow:
// 1. Start an inference node and trigger a restart whose first three stops the booting ML node answers with 502.
// 2. Assert the third stop came within 30 s and the restart ran within 30 s of the ML node answering.
func TestRestartMeetingABootingMLNodeRunsSoonAfterItAnswers(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		r.restartThroughBoot(3, 30*time.Second)
	})
}

// Test flow:
// 1. Start an inference node and take it through a container restart whose first two stops get 502.
// 2. Let it serve for ten minutes, then restart the container again with one 502.
// 3. Assert the second restart ran within 30 s, not after the backoff the first one's refused stops would have built.
func TestSecondContainerRestartDoesNotInheritTheRefusedStops(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.restartThroughBoot(2, 5*time.Minute)
		r.scriptHealthy("a", false)
		r.advance(10 * time.Minute)
		if health := r.status("a").Health; health != HealthOK {
			t.Fatalf("health ten minutes after the first restart = %v, want OK", health)
		}

		r.restartThroughBoot(1, 30*time.Second)
	})
}

// Test flow:
// 1. Start an inference node, trigger a restart and answer every stop with 502 while the state still answers.
// 2. Run ten minutes and assert the stops went past the quick retries and then backed off, 13 to 16 in all.
func TestStopsThatStayRefusedStopBeingRetriedQuickly(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.script(http.MethodPost, controlURL("a")+"/api/v1/stop", mlnodetest.Reply{Status: http.StatusBadGateway})
		r.triggerRestart("a")
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})

		r.advance(10 * time.Minute)

		if stops := r.stops("a"); stops < 13 || stops > 16 {
			t.Errorf("stops in ten minutes of 502 = %d, want 13 to 16", stops)
		}
	})
}

// Test flow:
// 1. Start an inference node, trigger a restart and hold its inference up so vLLM stays down.
// 2. Run 30 s and assert no serving probe was sent, because the verdict discards their answers while the restart runs.
// 3. Let the inference up finish and assert a serving probe follows within one probe interval and the node returns to OK.
func TestNoServingProbesAreSentWhileARestartRuns(t *testing.T) {
	withRig(t, func(r *rig) {
		health := servingURL("a") + "/health"
		gate := r.holdFirstAction("/inference/up")
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.triggerRestart("a")
		<-gate.entered
		sent := r.requests(http.MethodGet, health)

		r.advance(30 * time.Second)

		if during := r.requests(http.MethodGet, health) - sent; during != 0 {
			t.Errorf("%d serving probes during a running restart, want none", during)
		}
		gate.open()
		r.advance(suspectProbeInterval)
		if after := r.requests(http.MethodGet, health) - sent; after == 0 {
			t.Error("no serving probe after the restart finished")
		}
		if got := r.status("a").Health; got != HealthOK {
			t.Errorf("after the restart: health %v, want ok", got)
		}
	})
}

// Test flow:
// 1. Fail the restart of node a, then start a restart of node b whose inference up hangs, in a fleet of two where one restart may run.
// 2. Run past the backoff of a.
// 3. Assert a is held by the fleet cap and did not stop or start vLLM again while b's restart held the slot.
func TestRetryAfterAFailedRestartWaitsForTheFleetCap(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.scriptHealthy("b", false)
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/up", mlnodetest.Reply{Status: http.StatusInternalServerError})
		r.script(http.MethodPost, controlURL("b")+"/api/v1/inference/up", mlnodetest.Reply{Hang: true})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.link.Upsert(specFor("b", 2, ModeInference))
		r.start()
		r.triggerRestart("a")
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
		r.triggerRestart("b")

		r.advance(2 * time.Minute)

		held := r.status("a")
		if held.Health != HealthFailing || held.Hold != HoldFleetCap {
			t.Fatalf("a: health %v, hold %v; want failing under the fleet cap", held.Health, held.Hold)
		}
		if stops := r.requests(http.MethodPost, controlURL("a")+"/api/v1/stop"); stops != 1 {
			t.Fatalf("a stopped vLLM %d times, want 1", stops)
		}
	})
}

// Test flow:
// 1. Start an inference node whose vLLM accepts connections but never answers, with the longest serving timeout Validate accepts.
// 2. Run three minutes.
// 3. Assert three failed serving probes fit in the error window, so the node was restarted.
func TestHungVLLMIsRestartedWithTheLongestAcceptedServingTimeout(t *testing.T) {
	withRig(t, func(r *rig) {
		cfg := DefaultConfig()
		cfg.ServingTimeout = 5400 * time.Millisecond
		link, err := New(cfg, Deps{Transports: r.fake.Transports()})
		if err != nil {
			t.Fatalf("config rejected: %v", err)
		}
		r.link = link
		r.scriptHealthy("a", false)
		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{Hang: true})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		r.advance(3 * time.Minute)

		if stops := r.requests(http.MethodPost, controlURL("a")+"/api/v1/stop"); stops == 0 {
			t.Fatalf("hung vLLM never restarted: health %v, recent errors %d", r.status("a").Health, r.status("a").RecentErrors)
		}
	})
}

const betweenTheFirstAndSecondBackoff = restartBackoffBase + 30*time.Second

// Test flow:
// 1. Restart a node whose inference up succeeds, so it returns to OK.
// 2. Stay healthy for thirty minutes, restart it again, wait 90 s and meet the restart rule once more.
// 3. Assert a third restart runs: the second backoff was one minute because thirty minutes of OK start the doubling over.
func TestThirtyMinutesOfHealthStartTheBackoffOver(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.triggerRestart("a")
		r.advance(restartBackoffReset + time.Minute)
		r.triggerRestart("a")

		r.advance(betweenTheFirstAndSecondBackoff)
		r.triggerRestart("a")

		if stops := r.stops("a"); stops != 3 {
			t.Fatalf("stops %d, want a third restart after the one-minute backoff", stops)
		}
	})
}

// Test flow:
// 1. Restart a node whose inference up succeeds, so it returns to OK.
// 2. Stay healthy for one minute less than the reset time, restart it again, wait 90 s and meet the restart rule once more.
// 3. Assert no third restart runs: the second backoff was two minutes because the doubling had not started over.
func TestTwentyNineMinutesOfHealthKeepTheBackoffDoubling(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.triggerRestart("a")
		r.advance(restartBackoffReset - time.Minute)
		r.triggerRestart("a")

		r.advance(betweenTheFirstAndSecondBackoff)
		r.triggerRestart("a")

		if stops := r.stops("a"); stops != 2 {
			t.Fatalf("stops %d, want the third restart held by a two-minute backoff", stops)
		}
	})
}

// Test flow:
// 1. Restart a node whose inference up succeeds, then keep it Suspect for more than thirty minutes with one counted error every ten seconds.
// 2. Restart it again, wait 90 s and meet the restart rule once more.
// 3. Assert no third restart runs: thirty minutes without OK health do not start the doubling over.
func TestThirtyMinutesWithoutHealthKeepTheBackoffDoubling(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.triggerRestart("a")
		r.advance(restartConfirmTimeout)
		for elapsed := time.Duration(0); elapsed <= restartBackoffReset+time.Minute; elapsed += suspectErrorSpacing {
			r.outcome("a", OutcomeServerError)
			r.advance(suspectErrorSpacing)
		}
		if health := r.status("a").Health; health != HealthSuspect {
			t.Fatalf("setup: health %v after the errors, want suspect", health)
		}
		r.triggerRestart("a")

		r.advance(betweenTheFirstAndSecondBackoff)
		r.triggerRestart("a")

		if stops := r.stops("a"); stops != 2 {
			t.Fatalf("stops %d, want the third restart held by a two-minute backoff", stops)
		}
	})
}

// Test flow:
// 1. Restart a node whose vLLM serves badly, then report the ML node as stopped inside the restart confirm window.
// 2. Run 30 s.
// 3. Assert exactly one inference up was sent: the confirm window cannot redeploy outside the restart tracker.
func TestVLLMExitInsideTheRestartConfirmWindowGetsNoExtraUp(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		up := controlURL("a") + "/api/v1/inference/up"
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{Status: http.StatusServiceUnavailable})
		r.triggerRestart("a")
		if ups := r.requests(http.MethodPost, up); ups != 1 {
			t.Fatalf("setup: %d ups, want the restart's one", ups)
		}
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})

		r.advance(30 * time.Second)

		if ups := r.requests(http.MethodPost, up); ups != 1 {
			t.Fatalf("%d inference ups inside the confirm window, want 1", ups)
		}
	})
}

// Test flow:
// 1. Trigger a restart and hold the serving probe that would confirm it.
// 2. While it is held, report the ML node as stopped, then let the probe answer healthy.
// 3. Assert the restart is neither confirmed nor redeployed inside the confirm window, and runs again through the restart rule once the window ends.
func TestHealthyServingAnswerForAStoppedVLLMDoesNotConfirmTheRestart(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		up := controlURL("a") + "/api/v1/inference/up"
		gate := r.gateProbes("/health")
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.triggerRestart("a")
		gate.arm()
		r.advance(time.Second)
		select {
		case <-gate.entered:
		default:
			t.Fatal("setup: no serving probe was sent to confirm the restart")
		}
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
		r.advance(suspectProbeInterval)
		gate.open()

		r.advance(30 * time.Second)

		if health, ups := r.status("a").Health, r.requests(http.MethodPost, up); health != HealthRestarting || ups != 1 {
			t.Fatalf("inside the confirm window: health %v and %d inference ups, want restarting and the restart's one", health, ups)
		}
		r.advance(restartConfirmTimeout)
		if stops, ups := r.stops("a"), r.requests(http.MethodPost, up); stops != 2 || ups != 2 {
			t.Fatalf("after the confirm window: %d stops and %d inference ups, want a second restart", stops, ups)
		}
	})
}

// Test flow:
// 1. Fail a restart's inference up, then make the ML node report stopped, lose the control plane for ten seconds and bring it back.
// 2. Run until 50 s after the failed restart, still inside its one-minute backoff.
// 3. Assert no second inference up was sent: losing the control plane does not end the backoff.
func TestFailedRestartThenControlPlaneOutageGetsNoUpInsideBackoff(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		up := controlURL("a") + "/api/v1/inference/up"
		state := controlURL("a") + "/api/v1/state"
		r.script(http.MethodPost, up, mlnodetest.Reply{Status: http.StatusInternalServerError})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.triggerRestart("a")
		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{Status: http.StatusServiceUnavailable})
		r.script(http.MethodGet, state, mlnodetest.Reply{Body: stateStopped})
		r.advance(3 * time.Second)
		r.script(http.MethodGet, state, mlnodetest.Reply{Refuse: true})
		r.advance(10 * time.Second)
		if health := r.status("a").Health; health != HealthDown {
			t.Fatalf("setup: health %v, want down", health)
		}
		r.script(http.MethodGet, state, mlnodetest.Reply{Body: stateStopped})

		r.advance(37 * time.Second)

		if ups := r.requests(http.MethodPost, up); ups != 1 {
			t.Fatalf("%d inference ups inside the backoff, want the failed restart's one", ups)
		}
	})
}

// Test flow:
// 1. Start a validating node and trigger a restart whose inference up hangs.
// 2. Upsert the end of validation: inference mode, no stage, the same deployment.
// 3. Assert the restart keeps running and the node is still Restarting, not failed by a cancelled restart.
func TestEndOfValidationUpsertKeepsARunningRestart(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", true)
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/up", mlnodetest.Reply{Hang: true})
		r.link.Upsert(specFor("a", 1, ModePoCValidate))
		r.start()
		r.triggerRestart("a")
		next := specFor("a", 1, ModeInference)
		next.Desired.Stage = 0

		r.link.Upsert(next)
		r.advance(time.Second)

		if status := r.status("a"); status.Health != HealthRestarting || status.Acting != ActionRestart {
			t.Fatalf("health %v hold %v acting %v; want the restart still running", status.Health, status.Hold, status.Acting)
		}
	})
}

// Test flow:
// 1. Start an inference node and trigger a restart whose inference up hangs.
// 2. Upsert the same mode and deployment with another stage.
// 3. Assert the restart keeps running.
func TestStageOnlyUpsertKeepsARunningRestart(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/up", mlnodetest.Reply{Hang: true})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.triggerRestart("a")
		next := specFor("a", 1, ModeInference)
		next.Desired.Stage = 200

		r.link.Upsert(next)
		r.advance(time.Second)

		if status := r.status("a"); status.Health != HealthRestarting || status.Acting != ActionRestart {
			t.Fatalf("health %v hold %v acting %v; want the restart still running", status.Health, status.Hold, status.Acting)
		}
	})
}

// Test flow:
// 1. Start an inference node and trigger a restart whose inference up hangs.
// 2. Upsert a deployment with another fingerprint.
// 3. Assert the restart for the old deployment was cancelled.
func TestDeploymentChangeCancelsARunningRestart(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/up", mlnodetest.Reply{Hang: true})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.triggerRestart("a")
		next := specFor("a", 1, ModeInference)
		next.Desired.Deployment.Fingerprint = "other"

		r.link.Upsert(next)
		r.advance(time.Second)

		if status := r.status("a"); status.Acting == ActionRestart {
			t.Fatalf("restart of the old deployment still running, health %v", status.Health)
		}
	})
}

// Test flow:
// 1. Start an inference node whose inference up fails with a server error while the ML node reports stopped.
// 2. Run two minutes, so the up is retried.
// 3. Assert the chain status is FAILED, as the broker reports a node whose up keeps failing.
func TestNodeWhoseInferenceUpKeepsFailingReportsFailed(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/up", mlnodetest.Reply{Status: http.StatusInternalServerError})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		r.advance(2 * time.Minute)

		if status := r.status("a"); status.HardwareStatus().String() != "FAILED" {
			t.Fatalf("chain status %v with health %v, want FAILED", status.HardwareStatus(), status.Health)
		}
	})
}

// Test flow:
// 1. Start an inference node whose inference up fails, so it reports FAILED.
// 2. Make the ML node report inference with the desired model while the up keeps failing.
// 3. Assert the chain status is INFERENCE: a node that already is what Desired asks for is not failed.
func TestNodeServingItsDeploymentAfterAFailedUpReportsInference(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		state := controlURL("a") + "/api/v1/state"
		r.script(http.MethodGet, state, mlnodetest.Reply{Body: stateStopped})
		r.script(http.MethodPost, controlURL("a")+"/api/v1/inference/up", mlnodetest.Reply{Status: http.StatusInternalServerError})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.advance(10 * time.Second)
		if got := r.status("a").HardwareStatus().String(); got != "FAILED" {
			t.Fatalf("setup: chain status %v, want FAILED", got)
		}
		r.script(http.MethodGet, state, mlnodetest.Reply{Body: `{"state":"INFERENCE","version":"v1","loaded_model":"` + testModel + `"}`})

		r.advance(30 * time.Second)

		if status := r.status("a"); status.HardwareStatus().String() != "INFERENCE" {
			t.Fatalf("chain status %v with health %v, want INFERENCE", status.HardwareStatus(), status.Health)
		}
	})
}

// Test flow:
// 1. Start an inference node whose inference up fails, so it reports FAILED, then desire stopped, which the node already is.
// 2. Desire inference again with an inference up that hangs.
// 3. Assert the chain status is INFERENCE: the failure of the old desired state does not mark the new one.
func TestFailureOfAnOldDesiredStateDoesNotMarkTheNewOne(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		up := controlURL("a") + "/api/v1/inference/up"
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateStopped})
		r.script(http.MethodPost, up, mlnodetest.Reply{Status: http.StatusInternalServerError})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.advance(10 * time.Second)
		if got := r.status("a").HardwareStatus().String(); got != "FAILED" {
			t.Fatalf("setup: chain status %v, want FAILED", got)
		}
		r.link.Upsert(specFor("a", 1, ModeStopped))
		r.advance(time.Second)
		r.script(http.MethodPost, up, mlnodetest.Reply{Hang: true})

		r.link.Upsert(specFor("a", 1, ModeInference))
		r.advance(time.Second)

		if status := r.status("a"); status.HardwareStatus().String() != "INFERENCE" {
			t.Fatalf("chain status %v, acting %v, reason %q; want INFERENCE", status.HardwareStatus(), status.Acting, status.Reason)
		}
	})
}

// Test flow:
// 1. Restart a node whose /health answers 503, then make its state answer report inference_healthy false while /health hangs.
// 2. Advance three seconds, long enough for a control probe sent after the restart and shorter than the hung serving probe.
// 3. Assert the node, still restarting, gives the unhealthy report as its reason: evidence sent after the restart counts.
func TestUnhealthyInferenceReportedAfterARestartCountsAsEvidence(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{Status: http.StatusServiceUnavailable})
		r.triggerRestart("a")
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: stateInferenceDown})
		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{Hang: true})

		r.advance(3 * time.Second)

		status := r.status("a")
		if status.Health != HealthRestarting || status.Reason != inferenceUnhealthyReason {
			t.Fatalf("health %v, reason %q; want restarting with %q", status.Health, status.Reason, inferenceUnhealthyReason)
		}
	})
}

// Test flow:
// 1. Run a healthy inference node whose /health answers, as it does after users cancel requests an older devshardd reports as transport errors.
// 2. Report three transport-error outcomes 2 s apart.
// 3. Assert the node is Suspect and vLLM is not stopped, then advance past the error window and assert the node is OK again.
func TestTrafficErrorsWithAnAnsweringHealthProbeDoNotRestart(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.advance(defaultProbeInterval)

		for i := 0; i < errorsToRestart; i++ {
			r.outcome("a", OutcomeTransportError)
			r.advance(2 * time.Second)
		}

		if health := r.status("a").Health; health != HealthSuspect {
			t.Fatalf("after three transport errors: %v, want suspect", health)
		}
		r.advance(errorWindowSpan + defaultProbeInterval)
		if stops := r.stops("a"); stops != 0 {
			t.Fatalf("vLLM stopped %d times on a node whose /health answers", stops)
		}
		if health := r.status("a").Health; health != HealthOK {
			t.Fatalf("after the window: %v, want ok", health)
		}
	})
}

// Test flow:
// 1. Run a healthy inference node, then make /health answer 503.
// 2. Run until the three counted probe failures fall inside the error window.
// 3. Assert vLLM was stopped once and no traffic error was needed.
func TestFailingHealthProbesRestartWithoutTrafficErrors(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.advance(defaultProbeInterval)

		r.script(http.MethodGet, servingURL("a")+"/health", mlnodetest.Reply{Status: http.StatusServiceUnavailable})
		r.advance(defaultProbeInterval + errorsToRestart*suspectProbeInterval)

		if stops := r.stops("a"); stops != 1 {
			t.Fatalf("vLLM stopped %d times after failing probes, want 1", stops)
		}
	})
}
