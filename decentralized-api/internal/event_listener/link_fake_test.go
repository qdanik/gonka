package event_listener

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"decentralized-api/mlnode"
)

const linkWaitBound = 5 * time.Second

type testLink struct {
	mutex    sync.Mutex
	specs    map[mlnode.NodeID]mlnode.Spec
	statuses map[mlnode.NodeID]mlnode.Status
	history  map[mlnode.NodeID][]mlnode.Mode
	changed  chan struct{}
}

func newTestLink() *testLink {
	return &testLink{
		specs:    map[mlnode.NodeID]mlnode.Spec{},
		statuses: map[mlnode.NodeID]mlnode.Status{},
		history:  map[mlnode.NodeID][]mlnode.Mode{},
		changed:  make(chan struct{}),
	}
}

func (l *testLink) Upsert(spec mlnode.Spec) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.specs[spec.Node] = spec
	mode := spec.Desired.Mode
	status := mlnode.Status{
		Node:      spec.Node,
		Health:    mlnode.HealthOK,
		Observed:  mode,
		Desired:   mode,
		Converged: true,
	}
	if mode == mlnode.ModePoCGenerate {
		status.PoCStatus = "GENERATING"
	}
	l.statuses[spec.Node] = status
	if mode != mlnode.ModeUnknown {
		modes := l.history[spec.Node]
		if len(modes) == 0 || modes[len(modes)-1] != mode {
			l.history[spec.Node] = append(modes, mode)
		}
	}
	close(l.changed)
	l.changed = make(chan struct{})
}

func (l *testLink) Remove(node mlnode.NodeID) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	delete(l.specs, node)
	delete(l.statuses, node)
}

func (l *testLink) Status(node mlnode.NodeID) (mlnode.Status, bool) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	status, ok := l.statuses[node]
	return status, ok
}

func (l *testLink) Admission(mlnode.NodeID, mlnode.Mode) mlnode.Admission {
	return mlnode.Admission{Routable: true}
}

func (l *testLink) ReportOutcome(mlnode.NodeID, mlnode.Outcome) {}

func (l *testLink) modes(node string) []mlnode.Mode {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	return append([]mlnode.Mode(nil), l.history[mlnode.NodeID(node)]...)
}

func (l *testLink) spec(node string) (mlnode.Spec, bool) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	spec, ok := l.specs[mlnode.NodeID(node)]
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

func (l *testLink) waitForModes(t *testing.T, node string, want ...mlnode.Mode) {
	t.Helper()
	l.waitFor(t, node+" to be stated modes "+fmt.Sprintf("%v", want), func() bool { return equalModes(l.modes(node), want) })
}

func equalModes(a, b []mlnode.Mode) bool {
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
