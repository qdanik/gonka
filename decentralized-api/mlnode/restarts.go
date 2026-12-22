package mlnode

import (
	"math"
	"sync"
	"time"
)

// restartTracker tracks restarts across the fleet: the parallel-restart cap and the backoff between restarts of one node.
type restartTracker struct {
	mutex sync.Mutex
	nodes map[NodeID]*restartRecord
}

type restartRecord struct {
	inFlight    bool
	consecutive int
	nextAllowed time.Time

	stopsUnanswered int
	interrupted     int
}

// newRestartTracker returns an empty tracker.
func newRestartTracker() *restartTracker {
	return &restartTracker{nodes: map[NodeID]*restartRecord{}}
}

// restartCap returns how many nodes of a fleet may restart at once.
func restartCap(fleetSize int) int {
	return max(minimumRestartCap, int(math.Floor(float64(fleetSize)*restartCapFraction)))
}

// backoffAfter returns the wait after the nth consecutive restart of one node.
func backoffAfter(consecutive int) time.Duration {
	if consecutive < 1 {
		return 0
	}
	wait := restartBackoffBase
	for i := 1; i < consecutive && wait < restartBackoffMax; i++ {
		wait *= restartBackoffFactor
	}
	return min(wait, restartBackoffMax)
}

// Hold returns what would hold a restart of node now, or [HoldNone].
func (r *restartTracker) Hold(node NodeID, now time.Time, fleetSize int) HoldReason {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.holdLocked(node, now, fleetSize)
}

// Begin claims a restart slot for node and returns [HoldNone], or returns what holds the restart and claims nothing.
func (r *restartTracker) Begin(node NodeID, now time.Time, fleetSize int) HoldReason {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if hold := r.holdLocked(node, now, fleetSize); hold != HoldNone {
		return hold
	}
	record := r.recordLocked(node)
	record.inFlight = true
	record.consecutive++
	return HoldNone
}

// Finish releases the slot of node and starts its backoff, whether the restart succeeded or not.
func (r *restartTracker) Finish(node NodeID, now time.Time) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	record, found := r.nodes[node]
	if !found {
		return
	}
	record.inFlight = false
	record.stopsUnanswered, record.interrupted = 0, 0
	record.nextAllowed = now.Add(backoffAfter(record.consecutive))
}

// Interrupted releases the slot of a restart that an unavailable ML node cut short after its stop.
// The attempt does not count; a run of them backs off on its own, starting with a retry at once.
func (r *restartTracker) Interrupted(node NodeID, now time.Time) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	record, found := r.nodes[node]
	if !found {
		return
	}
	record.inFlight = false
	record.consecutive--
	record.stopsUnanswered = 0
	record.interrupted++
	record.nextAllowed = now.Add(backoffAfter(record.interrupted - 1))
}

// StopUnanswered releases the slot of a restart whose stop found the ML node unavailable, as a booting container is.
// The attempt does not count and is retried after [restartStopRetryDelay]; past [restartStopRetries] in a row the wait backs off.
func (r *restartTracker) StopUnanswered(node NodeID, now time.Time) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	record, found := r.nodes[node]
	if !found {
		return
	}
	record.inFlight = false
	record.consecutive--
	record.stopsUnanswered++
	wait := restartStopRetryDelay
	if beyond := record.stopsUnanswered - restartStopRetries; beyond > 0 {
		wait = backoffAfter(beyond)
	}
	record.nextAllowed = now.Add(wait)
}

// Abandon releases the slot of a restart that never started, without a backoff.
func (r *restartTracker) Abandon(node NodeID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if record, found := r.nodes[node]; found && record.inFlight {
		record.inFlight = false
		record.consecutive--
	}
}

// Reset starts the backoff of node over, once the node has stayed healthy for [restartBackoffReset]. A restart in flight keeps its count.
func (r *restartTracker) Reset(node NodeID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	if record, found := r.nodes[node]; found && !record.inFlight {
		record.consecutive, record.stopsUnanswered, record.interrupted = 0, 0, 0
	}
}

// Forget drops everything known about node.
func (r *restartTracker) Forget(node NodeID) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	delete(r.nodes, node)
}

func (r *restartTracker) recordLocked(node NodeID) *restartRecord {
	record, found := r.nodes[node]
	if !found {
		record = &restartRecord{}
		r.nodes[node] = record
	}
	return record
}

func (r *restartTracker) holdLocked(node NodeID, now time.Time, fleetSize int) HoldReason {
	if record, found := r.nodes[node]; found && (record.inFlight || now.Before(record.nextAllowed)) {
		return HoldBackoff
	}
	inFlight := 0
	for _, other := range r.nodes {
		if other.inFlight {
			inFlight++
		}
	}
	if inFlight >= restartCap(fleetSize) {
		return HoldFleetCap
	}
	return HoldNone
}
