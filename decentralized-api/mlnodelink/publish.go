package mlnodelink

import "time"

// publishLocked computes the node's status, stores it for lock-free readers and emits an event for every change.
func (n *node) publishLocked(now time.Time, extra ...EventKind) {
	next := n.statusLocked(now)
	prev := n.published
	var kinds []EventKind
	if prev.Node != noNode {
		kinds = changeKinds(prev, next)
	}
	kinds = append(kinds, extra...)

	prevAtNextRevision := prev
	prevAtNextRevision.Revision = next.Revision
	if prevAtNextRevision != next {
		next.Revision = prev.Revision + 1
	}
	n.published = next
	n.view.Store(&nodeView{status: next, capability: n.capability, maxConcurrent: n.spec.MaxConcurrent})
	for _, kind := range kinds {
		n.deps.events.publish(Event{Node: next.Node, Kind: kind, Status: next})
	}
}

func changeKinds(prev, next Status) []EventKind {
	var kinds []EventKind
	if prev.Health != next.Health {
		kinds = append(kinds, EventHealthChanged)
	}
	if prev.Observed != next.Observed || prev.Desired != next.Desired {
		kinds = append(kinds, EventModeChanged)
	}
	if !prev.Converged && next.Converged {
		kinds = append(kinds, EventConverged)
	}
	if next.Health == HealthFailing && prev.Hold != next.Hold {
		kinds = append(kinds, EventRestartHeld)
	}
	if prev.ValidationInference != next.ValidationInference {
		kinds = append(kinds, EventCapabilityChanged)
	}
	return kinds
}
