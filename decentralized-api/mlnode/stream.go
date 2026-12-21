package mlnode

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"common/logging"
	"decentralized-api/mlnode/client"
	"github.com/productscience/inference/x/inference/types"
)

// supportedStreamVersion is the lowest event_stream version in a state answer that makes the link open the stream.
const supportedStreamVersion = 1

// The reasons of the observations the stream makes.
const (
	streamSilentReason      = "event stream heartbeats missed"
	streamBackendDownReason = "ML node reports a vLLM backend down"
	streamLostReasonFormat  = "event stream lost: %v"
)

func signal(wake chan<- struct{}) {
	select {
	case wake <- struct{}{}:
	default:
	}
}

// reconnectDelay is the wait before reconnecting after attempt failed connections in a row: the base doubled per attempt up to the cap, then shortened by up to the jitter fraction.
// random is in [0, 1); the delay never exceeds [streamReconnectMax].
func reconnectDelay(attempt int, random float64) time.Duration {
	delay := streamReconnectBase
	for i := 0; i < attempt && delay < streamReconnectMax; i++ {
		delay *= 2
	}
	delay = min(delay, streamReconnectMax)
	return time.Duration(float64(delay) * (1 - streamReconnectJitter*random))
}

// streamLoop keeps one event stream connection open while the ML node advertises the stream, and polling covers the node while it is down.
func (n *node) streamLoop(ctx context.Context) {
	attempt := 0
	for {
		api, lastEventID, ok := n.awaitStream(ctx)
		if !ok {
			return
		}
		live := n.runStream(ctx, api, lastEventID)
		fresh := live || n.replacedClient(api)
		if fresh {
			attempt = 0
		}
		timer := time.NewTimer(reconnectDelay(attempt, rand.Float64()))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if !fresh {
			attempt++
		}
	}
}

// awaitStream waits until the ML node advertises the stream and returns the client and the id to resume from, read under one lock.
func (n *node) awaitStream(ctx context.Context) (api *client.Client, lastEventID string, ok bool) {
	for {
		n.mutex.Lock()
		if n.eventStream >= supportedStreamVersion {
			api, lastEventID = n.client, n.streamLastEventID
			n.mutex.Unlock()
			return api, lastEventID, true
		}
		n.mutex.Unlock()
		select {
		case <-ctx.Done():
			return nil, "", false
		case <-n.streamWake:
		}
	}
}

// replacedClient reports whether the node moved to another endpoint since api was taken, which ends the failures counted against the old one.
func (n *node) replacedClient(api *client.Client) bool {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	return api != n.client
}

// runStream serves one connection and reports whether it delivered an event.
// A connection that delivers nothing within [streamHelloTimeout] is dropped without a miss, so a proxy that buffers the stream leaves the node on polling.
func (n *node) runStream(ctx context.Context, api *client.Client, lastEventID string) bool {
	n.mutex.Lock()
	if api != n.client || n.stopped {
		n.mutex.Unlock()
		return false
	}
	connCtx, cancel := context.WithCancel(ctx)
	n.streamCancel = cancel
	n.mutex.Unlock()
	defer cancel()

	var silent atomic.Bool
	watchdog := time.AfterFunc(streamHelloTimeout, func() {
		silent.Store(true)
		cancel()
	})
	defer watchdog.Stop()

	reader, err := api.Events(connCtx, lastEventID)
	if err != nil {
		logging.Debug("ML node event stream not opened", types.Nodes, "node_id", n.nodeID(), "error", err)
		return false
	}
	defer func() { _ = reader.Close() }()

	live := false
	for {
		event, err := reader.Next()
		if err != nil {
			n.streamEnded(ctx, api, live, silent.Load(), err)
			return live
		}
		watchdog.Reset(streamLostAfter)
		live = true
		n.handleEvent(api, event)
	}
}

func (n *node) nodeID() NodeID {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	return n.spec.Node
}

// streamEnded ends the live state of the stream; a stream that had delivered events and ended on its own counts one control miss and asks for a probe.
func (n *node) streamEnded(ctx context.Context, api *client.Client, wasLive, silent bool, cause error) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	if !wasLive || api != n.client || n.stopped || ctx.Err() != nil {
		return
	}
	n.streamLive = false
	reason := fmt.Sprintf(streamLostReasonFormat, cause)
	if silent {
		reason = streamSilentReason
	}
	now := time.Now()
	n.applyLocked(observation{At: now, Started: now, plane: planeControl, source: sourceStream, Reason: reason})
	signal(n.controlKick)
}

// handleEvent turns one event into evidence. Any event proves the control plane answers; the ones that carry a state also update what the link knows of the node.
func (n *node) handleEvent(api *client.Client, event client.Event) {
	n.mutex.Lock()
	defer n.mutex.Unlock()
	if api != n.client || n.stopped {
		return
	}
	now := time.Now()
	n.streamLive = true
	if event.ID != "" {
		n.streamLastEventID = event.ID
	}
	switch event.Type {
	case client.EventHello:
		var hello client.HelloEvent
		if n.decodeLocked(event, &hello) {
			resync := n.streamBootID != "" && hello.BootID != n.streamBootID
			n.streamBootID = hello.BootID
			n.applyStateLocked(hello.State, now)
			if resync {
				signal(n.controlKick)
				signal(n.kick)
			}
			return
		}
	case client.EventState, client.EventPoW:
		var state client.State
		if n.decodeLocked(event, &state) {
			n.applyStateLocked(state, now)
			return
		}
	case client.EventBackend:
		var backend client.BackendEvent
		if n.decodeLocked(event, &backend) && !backend.Healthy && n.servesVLLMLocked() {
			n.applyLocked(observation{At: now, Started: now, plane: planeServing, source: sourceStream, CountsAsError: true, Reason: streamBackendDownReason})
			return
		}
	}
	n.applyLocked(observation{At: now, Started: now, plane: planeControl, OK: true, source: sourceStream})
}

func (n *node) decodeLocked(event client.Event, into any) bool {
	if err := event.Decode(into); err != nil {
		logging.Warn("ML node event stream: undecodable event", types.Nodes, "node_id", n.spec.Node, "type", event.Type, "error", err)
		return false
	}
	return true
}

// applyStateLocked feeds a state the ML node pushed as a control observation.
// An IDLE status after an active one is not taken from the push, as for a probe; a control probe reads it live.
func (n *node) applyStateLocked(state client.State, now time.Time) {
	obs := observation{At: now, Started: now, plane: planeControl, OK: true, source: sourceStream, State: &state}
	if state.State == client.StateInference && state.PoCStatus != pocStatusUnknown {
		if idleAfterActive(state.PoCStatus, n.pocStatus) {
			signal(n.controlKick)
		} else {
			obs.PoC = &client.PoCStatusResponseV2{Status: state.PoCStatus}
		}
	}
	n.applyLocked(obs)
}

// resetStreamLocked forgets what the stream knew of the previous endpoint, drops its connection and asks for a control probe, because the wait before the next one may be the relaxed one.
func (n *node) resetStreamLocked() {
	signal(n.controlKick)
	n.eventStream = 0
	n.streamLive = false
	n.streamBootID = ""
	n.streamLastEventID = ""
	if n.streamCancel != nil {
		n.streamCancel()
	}
}
