package mlnode

import (
	"fmt"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"decentralized-api/mlnode/mlnodetest"
)

const (
	bootFirst        = "boot-1"
	bootSecond       = "boot-2"
	heartbeatPayload = "{}"
	stateFormat      = `{"state":"INFERENCE","version":"v1","poc_validation_inference":%t,"loaded_model":"model-a","poc_status":%q,"inference_healthy":true,"event_stream":1}`
	backendDownEvent = `{"port":8001,"healthy":false}`
	backendUpEvent   = `{"port":8001,"healthy":true}`
	reconnectAfter   = 2 * streamReconnectBase
)

func streamingStateJSON(capable bool, pocStatus string) string {
	return fmt.Sprintf(stateFormat, capable, pocStatus)
}

// scriptStreaming scripts a healthy node whose state advertises the event stream and returns its stream.
func (r *rig) scriptStreaming(name string, capable bool) *mlnodetest.Stream {
	r.scriptHealthy(name, capable)
	r.script(http.MethodGet, controlURL(name)+"/api/v1/state", mlnodetest.Reply{Body: streamingStateJSON(capable, pocStatusIdle)})
	return r.fake.Stream(controlURL(name) + "/api/v1/events")
}

func (r *rig) controlProbes(name string) int {
	return r.requests(http.MethodGet, controlURL(name)+"/api/v1/state")
}

func (r *rig) servingProbes(name string) int {
	return r.requests(http.MethodGet, servingURL(name)+"/health")
}

func (r *rig) eventRequests(name string) int {
	return r.requests(http.MethodGet, controlURL(name)+"/api/v1/events")
}

func (r *rig) sendEvent(stream *mlnodetest.Stream, id, eventType, data string) {
	r.t.Helper()
	if err := stream.Send(id, eventType, data); err != nil {
		r.t.Fatalf("send %s: %v", eventType, err)
	}
	synctest.Wait()
}

func (r *rig) hello(stream *mlnodetest.Stream, boot string, capable bool) {
	r.t.Helper()
	if err := stream.Hello(boot, streamingStateJSON(capable, pocStatusIdle)); err != nil {
		r.t.Fatalf("hello: %v", err)
	}
	synctest.Wait()
}

// beat sends a heartbeat every streamHeartbeatInterval for the duration, as the ML node does.
func (r *rig) beat(stream *mlnodetest.Stream, boot string, duration time.Duration) {
	r.t.Helper()
	for elapsed := time.Duration(0); elapsed < duration; elapsed += streamHeartbeatInterval {
		r.advance(streamHeartbeatInterval)
		r.sendEvent(stream, boot+":0", "heartbeat", heartbeatPayload)
	}
}

// Test flow:
// 1. Start a node that advertises the stream and answer the stream with a hello.
// 2. Send heartbeats for 34 s and count the control and serving probes after the first 4 s, in which the node becomes OK.
// 3. Assert the stream is reported live, no control probe ran for the next 26 s and one for the 4 s after, and the serving probes kept their 5 s cadence.
func TestHelloRelaxesControlProbesAndLeavesServingProbes(t *testing.T) {
	withRig(t, func(r *rig) {
		stream := r.scriptStreaming("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		if stream.Connections() != 1 {
			t.Fatalf("stream connections after start = %d, want 1", stream.Connections())
		}

		r.hello(stream, bootFirst, false)
		r.beat(stream, bootFirst, 4*time.Second)
		controlBefore, servingBefore := r.controlProbes("a"), r.servingProbes("a")
		r.beat(stream, bootFirst, 26*time.Second)
		controlQuiet := r.controlProbes("a") - controlBefore
		r.beat(stream, bootFirst, 4*time.Second)

		if !r.status("a").EventStream {
			t.Error("status does not report the live stream")
		}
		if controlQuiet != 0 {
			t.Errorf("control probes in the 26 s after the node became OK = %d, want 0", controlQuiet)
		}
		if got := r.controlProbes("a") - controlBefore; got != 1 {
			t.Errorf("control probes in 30 s = %d, want 1", got)
		}
		if got := r.servingProbes("a") - servingBefore; got != 6 {
			t.Errorf("serving probes in 30 s = %d, want 6", got)
		}
	})
}

// Test flow:
// 1. Start a node that advertises the stream, accept the connection and never send a hello, as behind a buffering proxy.
// 2. Run the clock past the hello timeout and past the reconnect delay.
// 3. Assert the node stays OK on 5 s control probes, reports no stream, and the stream was requested again.
func TestNoHelloKeepsPollingAndRetries(t *testing.T) {
	withRig(t, func(r *rig) {
		stream := r.scriptStreaming("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		r.advance(streamHelloTimeout + reconnectAfter)
		controlBefore := r.controlProbes("a")
		r.advance(defaultProbeInterval)

		status := r.status("a")
		if status.EventStream || status.Health != HealthOK {
			t.Errorf("stream %v, health %v; want no stream and OK", status.EventStream, status.Health)
		}
		if got := r.controlProbes("a") - controlBefore; got != 1 {
			t.Errorf("control probes in 5 s = %d, want 1", got)
		}
		if stream.Connections() < 2 {
			t.Errorf("stream connections = %d, want a retry after the hello timeout", stream.Connections())
		}
	})
}

// Test flow:
// 1. Start a node, answer with a hello, then refuse the control port and send no heartbeat.
// 2. Run to just before the missed-heartbeat limit and then to the limit.
// 3. Assert the node is not Down before the limit, the lost stream is reported at the limit with one immediate probe, and the node is Down two probes later: the lost stream counted as the first control miss.
func TestMissedHeartbeatsCountAsAControlMiss(t *testing.T) {
	withRig(t, func(r *rig) {
		stream := r.scriptStreaming("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.hello(stream, bootFirst, false)
		const settled = 4 * time.Second
		r.advance(settled)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Refuse: true})

		r.advance(streamLostAfter - settled - time.Nanosecond)
		probesBefore := r.controlProbes("a")
		r.advance(time.Nanosecond)

		if r.status("a").EventStream {
			t.Error("the stream is still reported live after the heartbeats stopped")
		}
		if got := r.controlProbes("a") - probesBefore; got != 1 {
			t.Errorf("control probes at the limit = %d, want 1 immediate probe", got)
		}
		if health := r.status("a").Health; health == HealthDown {
			t.Fatalf("health = %v right after one miss and one failed probe, want not Down yet", health)
		}
		r.advance(suspectProbeInterval)
		if health := r.status("a").Health; health != HealthDown {
			t.Errorf("health = %v two probes after the lost stream, want Down", health)
		}
	})
}

// Test flow:
// 1. Start a node, answer with a hello, then reset the connection while the control port still answers.
// 2. Assert the reset triggers one immediate control probe and the node stays OK.
// 3. Repeat with a refused control port and assert the reset counted as a control miss: the node is Down one probe after the reset's own.
func TestStreamResetProbesAtOnceAndCountsAControlMiss(t *testing.T) {
	withRig(t, func(r *rig) {
		stream := r.scriptStreaming("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.hello(stream, bootFirst, false)
		probesBefore := r.controlProbes("a")

		stream.Reset()
		synctest.Wait()

		if got := r.controlProbes("a") - probesBefore; got != 1 {
			t.Fatalf("control probes after the reset = %d, want 1", got)
		}
		if health := r.status("a").Health; health != HealthOK {
			t.Fatalf("health after a reset with a live control plane = %v, want OK", health)
		}

		r.advance(reconnectAfter)
		r.hello(stream, bootFirst, false)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Refuse: true})
		stream.Reset()
		synctest.Wait()
		r.advance(suspectProbeInterval)

		if health := r.status("a").Health; health != HealthDown {
			t.Errorf("health = %v, want Down: the reset and two failed probes are three control misses", health)
		}
	})
}

// Test flow:
// 1. Start a node, answer with a hello for one boot, then end the connection.
// 2. Let the node reconnect and answer with a hello for another boot.
// 3. Assert the first connection sent no Last-Event-ID, the reconnect sent the last id of the first boot, the new boot caused one immediate control probe and one immediate serving probe, and the next reconnect sent an id of the new boot.
func TestNewBootIDResyncsAndResetsLastEventID(t *testing.T) {
	withRig(t, func(r *rig) {
		stream := r.scriptStreaming("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.hello(stream, bootFirst, false)
		r.sendEvent(stream, bootFirst+":7", "state", streamingStateJSON(false, pocStatusIdle))
		stream.Close()
		synctest.Wait()
		r.advance(reconnectAfter)
		controlBefore, servingBefore := r.controlProbes("a"), r.servingProbes("a")

		r.hello(stream, bootSecond, false)

		if got := r.controlProbes("a") - controlBefore; got != 1 {
			t.Errorf("control probes on the new boot = %d, want 1", got)
		}
		if got := r.servingProbes("a") - servingBefore; got != 1 {
			t.Errorf("serving probes on the new boot = %d, want 1", got)
		}
		stream.Close()
		synctest.Wait()
		r.advance(reconnectAfter)
		ids := stream.LastEventIDs()
		if len(ids) != 3 || ids[0] != "" || ids[1] != bootFirst+":7" || ids[2] != bootSecond+":0" {
			t.Errorf("Last-Event-ID of the connections = %q, want [\"\" %q %q]", ids, bootFirst+":7", bootSecond+":0")
		}
	})
}

// Test flow:
// 1. Start a serving node on a live stream and send a backend-up event, then a backend-down event.
// 2. Assert the up event adds no error and the down event adds exactly one counted error, with the node still routable.
// 3. Start a node that does not serve vLLM, send a backend-down event, and assert it counts nothing.
func TestBackendDownEventCountsOneServingError(t *testing.T) {
	withRig(t, func(r *rig) {
		stream := r.scriptStreaming("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.hello(stream, bootFirst, false)

		r.sendEvent(stream, bootFirst+":1", "backend", backendUpEvent)
		upErrors := r.status("a").RecentErrors
		r.sendEvent(stream, bootFirst+":2", "backend", backendDownEvent)
		status := r.status("a")

		if upErrors != 0 || status.RecentErrors != 1 {
			t.Errorf("errors after up = %d and after down = %d, want 0 and 1", upErrors, status.RecentErrors)
		}
		if !status.Routable() {
			t.Errorf("health = %v, want a node with one error to stay routable", status.Health)
		}

		stopped := r.scriptStreaming("b", false)
		r.script(http.MethodGet, controlURL("b")+"/api/v1/state", mlnodetest.Reply{Body: `{"state":"STOPPED","version":"v1","event_stream":1}`})
		r.link.Upsert(specFor("b", 2, ModeStopped))
		synctest.Wait()
		r.hello(stopped, bootFirst, false)
		r.sendEvent(stopped, bootFirst+":1", "backend", backendDownEvent)

		if got := r.status("b").RecentErrors; got != 0 {
			t.Errorf("errors of a node that serves no vLLM = %d, want 0", got)
		}
	})
}

// Test flow:
// 1. With the switch off, start a node that advertises the stream. With the switch on, start a node that does not advertise it.
// 2. Run the clock past the hello timeout and the retry delay.
// 3. Assert neither node was asked for events.
func TestStreamIsOpenedOnlyWhenEnabledAndAdvertised(t *testing.T) {
	disabled := DefaultConfig()
	disabled.EventStreamEnabled = false
	withRigConfig(t, disabled, func(r *rig) {
		r.scriptStreaming("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		r.advance(streamHelloTimeout + streamReconnectMax)

		if got := r.eventRequests("a"); got != 0 {
			t.Errorf("events requests with the switch off = %d, want 0", got)
		}
	})
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.fake.Stream(controlURL("a") + "/api/v1/events")
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		r.advance(streamHelloTimeout + streamReconnectMax)

		if got := r.eventRequests("a"); got != 0 {
			t.Errorf("events requests to a node that does not advertise the stream = %d, want 0", got)
		}
	})
}

// Test flow:
// 1. Start a capable node on a live stream with heartbeats, so control probes are 30 s apart.
// 2. Run to 30 s, twice the age at which a probe-only reading would have gone stale.
// 3. Assert the capability is still known, and fails closed once the heartbeats stop.
func TestHeartbeatsKeepTheCapabilityFresh(t *testing.T) {
	withRig(t, func(r *rig) {
		stream := r.scriptStreaming("a", true)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.hello(stream, bootFirst, true)

		r.beat(stream, bootFirst, 2*capabilityMaxAge)
		fresh := r.status("a").ValidationInference
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Refuse: true})
		r.advance(capabilityMaxAge + time.Second)
		stale := r.status("a").ValidationInference

		if fresh != CapabilityYes || stale != CapabilityUnknown {
			t.Errorf("capability with heartbeats = %v and after they stopped = %v, want yes and unknown", fresh, stale)
		}
	})
}

// Test flow:
// 1. Start a node on a live stream with the capability off and a PoC status IDLE.
// 2. Send a state event that turns the capability on, then a pow event that reports GENERATING.
// 3. Assert the status shows both at once with no extra control probe.
func TestStateEventsUpdateCapabilityAndPoCStatusAtOnce(t *testing.T) {
	withRig(t, func(r *rig) {
		stream := r.scriptStreaming("a", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.hello(stream, bootFirst, false)
		probesBefore := r.controlProbes("a")

		r.sendEvent(stream, bootFirst+":1", "state", streamingStateJSON(true, pocStatusIdle))
		capability := r.status("a").ValidationInference
		r.sendEvent(stream, bootFirst+":2", "pow", streamingStateJSON(true, "GENERATING"))

		if capability != CapabilityYes {
			t.Errorf("capability after the state event = %v, want yes", capability)
		}
		if got := r.status("a").PoCStatus; got != "GENERATING" {
			t.Errorf("PoC status after the pow event = %q, want GENERATING", got)
		}
		if got := r.controlProbes("a") - probesBefore; got != 0 {
			t.Errorf("control probes = %d, want none", got)
		}
	})
}

// Test flow:
// 1. Start a node on a live stream, then move it to another endpoint with its own stream.
// 2. Run the clock past the reconnect delay.
// 3. Assert the old connection ended and the new endpoint was asked for events once it advertised the stream.
func TestEndpointChangeMovesTheStream(t *testing.T) {
	withRig(t, func(r *rig) {
		old := r.scriptStreaming("a", false)
		moved := r.scriptStreaming("a2", false)
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.hello(old, bootFirst, false)

		next := specFor("a", 1, ModeInference)
		next.Endpoint = Endpoint{ControlURL: controlURL("a2"), ServingURL: servingURL("a2")}
		r.link.Upsert(next)
		r.advance(streamReconnectBase)

		if err := old.Send(bootFirst+":1", "heartbeat", heartbeatPayload); err == nil {
			t.Error("the connection to the old endpoint is still open")
		}
		if moved.Connections() != 1 {
			t.Errorf("connections to the new endpoint = %d, want 1", moved.Connections())
		}
	})
}

// Test flow:
// 1. Compute the reconnect delay for growing attempts with the lowest and highest random value.
// 2. Assert it doubles from the base up to the cap, is shortened by at most the jitter fraction, and never passes the cap.
func TestReconnectDelayDoublesToTheCapWithJitter(t *testing.T) {
	cases := []struct {
		attempt int
		random  float64
		want    time.Duration
	}{
		{0, 0, streamReconnectBase},
		{0, 1, streamReconnectBase / 2},
		{1, 0, 2 * streamReconnectBase},
		{3, 0, 8 * streamReconnectBase},
		{5, 0, streamReconnectMax},
		{40, 0, streamReconnectMax},
		{40, 1, streamReconnectMax / 2},
	}
	for _, c := range cases {
		if got := reconnectDelay(c.attempt, c.random); got != c.want {
			t.Errorf("reconnectDelay(%d, %v) = %v, want %v", c.attempt, c.random, got, c.want)
		}
	}
}

// Test flow:
// 1. Start a node that advertises the stream but answers every events request with 404.
// 2. Run the clock for two minutes.
// 3. Assert the node stays OK on polling, and the retries came at least as often as the cap allows: no wait passed the reconnect maximum.
func TestRetriesNeverWaitPastTheReconnectMaximum(t *testing.T) {
	const window = 4 * streamReconnectMax
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: streamingStateJSON(false, pocStatusIdle)})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()

		r.advance(window)

		if got := r.status("a"); got.Health != HealthOK || got.EventStream {
			t.Errorf("health %v, stream %v; want OK on polling", got.Health, got.EventStream)
		}
		if got, atLeast := r.eventRequests("a"), 1+int(window/streamReconnectMax); got < atLeast {
			t.Errorf("events requests in %v = %d, want at least %d", window, got, atLeast)
		}
	})
}

// Test flow:
// 1. Start a node that advertises the stream while the endpoint answers 404 for 100 s, so the failed attempts grow the reconnect delay toward its cap.
// 2. Serve the stream, answer with a hello, and end the connection.
// 3. Assert the node reconnects within the base delay, not the delay the earlier failures had grown to.
func TestReconnectAfterALiveStreamStartsFromTheBaseDelay(t *testing.T) {
	withRig(t, func(r *rig) {
		r.scriptHealthy("a", false)
		r.script(http.MethodGet, controlURL("a")+"/api/v1/state", mlnodetest.Reply{Body: streamingStateJSON(false, pocStatusIdle)})
		r.link.Upsert(specFor("a", 1, ModeInference))
		r.start()
		r.advance(100 * time.Second)
		stream := r.fake.Stream(controlURL("a") + "/api/v1/events")
		for waited := time.Duration(0); stream.Connections() == 0 && waited < streamReconnectMax; waited += time.Second {
			r.advance(time.Second)
		}
		if stream.Connections() != 1 {
			t.Fatalf("connections once the stream is served = %d, want 1", stream.Connections())
		}
		r.hello(stream, bootFirst, false)

		stream.Close()
		synctest.Wait()
		r.advance(streamReconnectBase)

		if stream.Connections() != 2 {
			t.Errorf("connections one base delay after a live stream ended = %d, want 2", stream.Connections())
		}
	})
}
