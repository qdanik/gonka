package mlnodelink

import (
	"sync"
	"time"
)

// JobKey identifies one validation job: whose artifacts are checked, for which model, in which PoC stage.
type JobKey struct {
	Stage     int64
	Model     string
	Validatee string
}

// validationLedger counts the validation jobs dispatched to each node and not yet answered or expired.
// Safe for concurrent use; it reads no clock.
type validationLedger struct {
	mutex sync.Mutex
	jobs  map[NodeID]map[JobKey]time.Time
}

// newValidationLedger returns an empty ledger.
func newValidationLedger() *validationLedger {
	return &validationLedger{jobs: map[NodeID]map[JobKey]time.Time{}}
}

// Dispatched records a job the node accepted. A job that was not accepted must not be recorded.
func (l *validationLedger) Dispatched(key JobKey, node NodeID, at time.Time) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if l.jobs[node] == nil {
		l.jobs[node] = map[JobKey]time.Time{}
	}
	l.jobs[node][key] = at
}

// Answered removes the job a verdict answers and returns the node that held it.
// A non-empty node names the executor. An empty node attributes the verdict to the only node holding the key, and releases nobody when the key is ambiguous. A repeated verdict is a no-op.
func (l *validationLedger) Answered(key JobKey, node NodeID) (NodeID, bool) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if node == noNode {
		holders := l.holdersLocked(key)
		if len(holders) != 1 {
			return noNode, false
		}
		node = holders[0]
	}
	if _, held := l.jobs[node][key]; !held {
		return noNode, false
	}
	delete(l.jobs[node], key)
	return node, true
}

// Expire drops the jobs dispatched at least [validationJobExpiry] before now and returns the nodes whose count changed.
func (l *validationLedger) Expire(now time.Time) []NodeID {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	var changed []NodeID
	for node, jobs := range l.jobs {
		for key, at := range jobs {
			if now.Sub(at) >= validationJobExpiry {
				delete(jobs, key)
				if len(changed) == 0 || changed[len(changed)-1] != node {
					changed = append(changed, node)
				}
			}
		}
	}
	return changed
}

// Forget drops every job of a stage and returns the nodes whose count changed.
func (l *validationLedger) Forget(stage int64) []NodeID {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	var changed []NodeID
	for node, jobs := range l.jobs {
		touched := false
		for key := range jobs {
			if key.Stage == stage {
				delete(jobs, key)
				touched = true
			}
		}
		if touched {
			changed = append(changed, node)
		}
	}
	return changed
}

// DropNode forgets everything held by a node that was removed.
func (l *validationLedger) DropNode(node NodeID) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	delete(l.jobs, node)
}

// Outstanding returns the number of jobs held by node across all stages that were dispatched less than [validationJobExpiry] before now.
func (l *validationLedger) Outstanding(node NodeID, now time.Time) int {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	count := 0
	for _, at := range l.jobs[node] {
		if now.Sub(at) < validationJobExpiry {
			count++
		}
	}
	return count
}

func (l *validationLedger) holdersLocked(key JobKey) []NodeID {
	var holders []NodeID
	for node, jobs := range l.jobs {
		if _, held := jobs[key]; held {
			holders = append(holders, node)
		}
	}
	return holders
}
