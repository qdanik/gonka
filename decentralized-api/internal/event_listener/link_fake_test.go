package event_listener

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"decentralized-api/mlnodelink"
)

const linkWaitBound = 5 * time.Second

type testLink struct {
	mutex    sync.Mutex
	specs    map[mlnodelink.NodeID]mlnodelink.Spec
	statuses map[mlnodelink.NodeID]mlnodelink.Status
	history  map[mlnodelink.NodeID][]mlnodelink.Mode
	changed  chan struct{}
}

func newTestLink() *testLink {
	return &testLink{
		specs:    map[mlnodelink.NodeID]mlnodelink.Spec{},
		statuses: map[mlnodelink.NodeID]mlnodelink.Status{},
		history:  map[mlnodelink.NodeID][]mlnodelink.Mode{},
		changed:  make(chan struct{}),
	}
}

func (l *testLink) Upsert(spec mlnodelink.Spec) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.specs[spec.Node] = spec
	mode := spec.Desired.Mode
	status := mlnodelink.Status{
		Node:      spec.Node,
		Health:    mlnodelink.HealthOK,
		Observed:  mode,
		Desired:   mode,
		Converged: true,
	}
	if mode == mlnodelink.ModePoCGenerate {
		status.PoCStatus = "GENERATING"
	}
	l.statuses[spec.Node] = status
	if mode != mlnodelink.ModeUnknown {
		modes := l.history[spec.Node]
		if len(modes) == 0 || modes[len(modes)-1] != mode {
			l.history[spec.Node] = append(modes, mode)
		}
	}
	close(l.changed)
	l.changed = make(chan struct{})
}

func (l *testLink) Remove(node mlnodelink.NodeID) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	delete(l.specs, node)
	delete(l.statuses, node)
}

func (l *testLink) Status(node mlnodelink.NodeID) (mlnodelink.Status, bool) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	status, ok := l.statuses[node]
	return status, ok
}

func (l *testLink) Admission(mlnodelink.NodeID, mlnodelink.Mode) mlnodelink.Admission {
	return mlnodelink.Admission{Routable: true}
}

func (l *testLink) ReportOutcome(mlnodelink.NodeID, mlnodelink.Outcome) {}

func (l *testLink) modes(node string) []mlnodelink.Mode {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return append([]mlnodelink.Mode(nil), l.history[mlnodelink.NodeID(node)]...)
}

func (l *testLink) spec(node string) (mlnodelink.Spec, bool) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	spec, ok := l.specs[mlnodelink.NodeID(node)]
	return spec, ok
}

func (l *testLink) waitFor(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.NewTimer(linkWaitBound)
	defer deadline.Stop()
	for {
		l.mutex.Lock()
		changed := l.changed
		l.mutex.Unlock()
		if condition() {
			return
		}
		select {
		case <-changed:
		case <-deadline.C:
			t.Fatalf("timed out after %s waiting for %s", linkWaitBound, what)
		}
	}
}

func (l *testLink) waitForModes(t *testing.T, node string, want ...mlnodelink.Mode) {
	t.Helper()
	l.waitFor(t, node+" to be stated modes "+fmt.Sprintf("%v", want), func() bool { return equalModes(l.modes(node), want) })
}

func equalModes(a, b []mlnodelink.Mode) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
