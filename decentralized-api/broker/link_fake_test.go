package broker

import (
	"sync"
	"testing"
	"time"

	"decentralized-api/mlnodelink"

	"github.com/productscience/inference/x/inference/types"
)

func createTestNode(id string) *NodeWithState {
	return &NodeWithState{
		Node: Node{
			Id:               id,
			Host:             "test-host",
			InferencePort:    8080,
			PoCPort:          8081,
			InferenceSegment: "/inference",
			PoCSegment:       "/poc",
			MaxConcurrent:    5,
			NodeNum:          1,
		},
		State: NodeState{
			AdminState:   AdminState{Enabled: true},
			EpochModels:  make(map[string]types.Model),
			EpochMLNodes: make(map[string]types.MLNodeInfo),
		},
	}
}

type fakeLink struct {
	mutex      sync.Mutex
	specs      map[mlnodelink.NodeID]mlnodelink.Spec
	statuses   map[mlnodelink.NodeID]mlnodelink.Status
	admissions map[mlnodelink.NodeID]mlnodelink.Admission
	outcomes   map[mlnodelink.NodeID][]mlnodelink.Outcome
	removed    []mlnodelink.NodeID
	changed    chan struct{}
}

func newFakeLink() *fakeLink {
	return &fakeLink{
		specs:      map[mlnodelink.NodeID]mlnodelink.Spec{},
		statuses:   map[mlnodelink.NodeID]mlnodelink.Status{},
		admissions: map[mlnodelink.NodeID]mlnodelink.Admission{},
		outcomes:   map[mlnodelink.NodeID][]mlnodelink.Outcome{},
		changed:    make(chan struct{}),
	}
}

func (f *fakeLink) Upsert(spec mlnodelink.Spec) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.specs[spec.Node] = spec
	close(f.changed)
	f.changed = make(chan struct{})
}

func (f *fakeLink) Remove(node mlnodelink.NodeID) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	delete(f.specs, node)
	f.removed = append(f.removed, node)
}

func (f *fakeLink) Status(node mlnodelink.NodeID) (mlnodelink.Status, bool) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	status, ok := f.statuses[node]
	return status, ok
}

func (f *fakeLink) Admission(node mlnodelink.NodeID, _ mlnodelink.Mode) mlnodelink.Admission {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return f.admissions[node]
}

func (f *fakeLink) ReportOutcome(node mlnodelink.NodeID, outcome mlnodelink.Outcome) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.outcomes[node] = append(f.outcomes[node], outcome)
}

func (f *fakeLink) setStatus(node string, status mlnodelink.Status) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	status.Node = mlnodelink.NodeID(node)
	f.statuses[status.Node] = status
}

func (f *fakeLink) setAdmission(node string, admission mlnodelink.Admission) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	f.admissions[mlnodelink.NodeID(node)] = admission
}

func (f *fakeLink) spec(node string) (mlnodelink.Spec, bool) {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	spec, ok := f.specs[mlnodelink.NodeID(node)]
	return spec, ok
}

func (f *fakeLink) specCount() int {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return len(f.specs)
}

func (f *fakeLink) removedNodes() []mlnodelink.NodeID {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return append([]mlnodelink.NodeID(nil), f.removed...)
}

func (f *fakeLink) outcomesOf(node string) []mlnodelink.Outcome {
	f.mutex.Lock()
	defer f.mutex.Unlock()
	return append([]mlnodelink.Outcome(nil), f.outcomes[mlnodelink.NodeID(node)]...)
}

const linkWaitBound = 5 * time.Second

func (f *fakeLink) waitForSpec(t *testing.T, node, what string, condition func(mlnodelink.Spec) bool) {
	t.Helper()
	deadline := time.NewTimer(linkWaitBound)
	defer deadline.Stop()
	for {
		f.mutex.Lock()
		spec, ok := f.specs[mlnodelink.NodeID(node)]
		changed := f.changed
		f.mutex.Unlock()
		if ok && condition(spec) {
			return
		}
		select {
		case <-changed:
		case <-deadline.C:
			t.Fatalf("timed out after %s waiting for %s of node %s", linkWaitBound, what, node)
		}
	}
}
