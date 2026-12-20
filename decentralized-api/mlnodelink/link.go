package mlnodelink

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"decentralized-api/mlnodelink/mlnodeapi"
	"decentralized-api/observability"
)

// Link is what the rest of dapi uses to talk to its ML nodes.
type Link interface {
	Start(ctx context.Context) error
	Stop()
	// Upsert is level-triggered and idempotent; it bumps the node's generation when Desired changes.
	Upsert(spec Spec)
	Remove(node NodeID)
	Status(node NodeID) (Status, bool)
	Snapshot() []Status
	// Subscribe returns events and a cancel function. A slow subscriber keeps the latest event per node and kind, the last one it reads for a node carrying that node's newest status, and never blocks the link; Stop closes the channel.
	Subscribe(buffer int) (<-chan Event, func())

	// Admission is the routing hot path. It takes only the validation ledger lock.
	Admission(node NodeID, desiredByBroker Mode) Admission

	ReportOutcome(node NodeID, o Outcome)
	DispatchValidation(ctx context.Context, node NodeID, job ValidationJob) error
	RecordVerdict(model string, verdict mlnodeapi.ValidatedResultV2)
	// ForgetValidationStage drops the jobs of a stage at the end of its validation phase.
	ForgetValidationStage(stage int64)
	ValidationExecutors(model string) []NodeID
}

// Deps are the collaborators of a [Service] that tests replace.
// The zero value uses the real transports.
type Deps struct {
	Transports *mlnodeapi.Transports
}

// Service is the [Link] implementation.
type Service struct {
	cfg    Config
	ledger *validationLedger
	events *hub
	deps   *nodeDeps

	nodes atomic.Pointer[map[NodeID]*node]

	mutex   sync.Mutex
	runCtx  context.Context
	stopRun context.CancelFunc
	running sync.WaitGroup
	retired map[*node]struct{}
}

var _ Link = (*Service)(nil)

// New returns a link that is not running until [Service.Start].
func New(cfg Config, deps Deps) (*Service, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if deps.Transports == nil {
		deps.Transports = mlnodeapi.NewTransports()
	}
	s := &Service{cfg: cfg, ledger: newValidationLedger(), events: newHub(), retired: map[*node]struct{}{}}
	s.nodes.Store(&map[NodeID]*node{})
	s.deps = &nodeDeps{
		cfg:       cfg,
		restarts:  newRestartTracker(),
		ledger:    s.ledger,
		events:    s.events,
		fleetSize: func() int { return len(*s.nodes.Load()) },
		transport: deps.Transports,
	}
	return s, nil
}

// Start begins probing every node and any node added later.
func (s *Service) Start(ctx context.Context) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.runCtx != nil {
		return errors.New("already started")
	}
	s.runCtx, s.stopRun = context.WithCancel(ctx)
	for _, n := range *s.nodes.Load() {
		n.start(s.runCtx)
	}
	runCtx := s.runCtx
	s.running.Go(func() { s.expireLoop(runCtx) })
	return nil
}

// Stop ends probing and actions and waits for them to finish.
func (s *Service) Stop() {
	s.mutex.Lock()
	stop := s.stopRun
	s.mutex.Unlock()
	if stop == nil {
		return
	}
	stop()
	s.running.Wait()
	s.mutex.Lock()
	waiting := slices.Collect(maps.Keys(s.retired))
	s.mutex.Unlock()
	for _, n := range *s.nodes.Load() {
		waiting = append(waiting, n)
	}
	for _, n := range waiting {
		n.wait()
	}
	s.events.closeAll()
}

// Upsert creates the node or updates its spec.
func (s *Service) Upsert(spec Spec) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	current := *s.nodes.Load()
	if existing, found := current[spec.Node]; found {
		existing.setSpec(spec)
		return
	}
	created := newNode(spec, s.deps)
	next := make(map[NodeID]*node, len(current)+1)
	for id, n := range current {
		next[id] = n
	}
	next[spec.Node] = created
	s.nodes.Store(&next)
	if s.runCtx != nil {
		created.start(s.runCtx)
	}
}

// Remove stops the node and forgets its restarts and validation jobs.
func (s *Service) Remove(id NodeID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	current := *s.nodes.Load()
	removed, found := current[id]
	if !found {
		return
	}
	next := make(map[NodeID]*node, len(current))
	for other, n := range current {
		if other != id {
			next[other] = n
		}
	}
	s.nodes.Store(&next)
	removed.stop()
	observability.DeleteMLNodePingMetrics(string(id))
	s.retired[removed] = struct{}{}
	go s.release(removed)
	s.deps.restarts.Forget(id)
	s.ledger.DropNode(id)
}

// release drops a removed node from the retired set once its loops and actions have ended.
func (s *Service) release(removed *node) {
	removed.wait()
	s.mutex.Lock()
	defer s.mutex.Unlock()
	delete(s.retired, removed)
}

// Status returns the current status of a node.
func (s *Service) Status(id NodeID) (Status, bool) {
	n := s.node(id)
	if n == nil {
		return Status{}, false
	}
	return n.status(time.Now()), true
}

// Snapshot returns the status of every node, ordered by id.
func (s *Service) Snapshot() []Status {
	now := time.Now()
	var statuses []Status
	for _, n := range s.snapshotNodes() {
		statuses = append(statuses, n.status(now))
	}
	sort.Slice(statuses, func(i, j int) bool { return statuses[i].Node < statuses[j].Node })
	return statuses
}

// Subscribe returns a channel of events and a function that ends the subscription.
func (s *Service) Subscribe(buffer int) (<-chan Event, func()) {
	return s.events.subscribe(buffer)
}

// Admission answers whether node may take one more inference request while the broker wants it in desiredByBroker.
func (s *Service) Admission(id NodeID, desiredByBroker Mode) Admission {
	n := s.node(id)
	if n == nil {
		return Admission{Reason: "unknown node"}
	}
	view := n.view.Load()
	status := view.status
	now := time.Now()
	status.ValidationInference = capabilityAt(view.capability, now)
	status.ValidationOutstanding = s.ledger.Outstanding(id, now)
	return admit(status, desiredByBroker, view.maxConcurrent, s.cfg.ValidationInferenceShare)
}

// ReportOutcome feeds the result of a real inference request to the node's verdict.
func (s *Service) ReportOutcome(id NodeID, o Outcome) {
	if n := s.node(id); n != nil {
		n.reportOutcome(o)
	}
}

func (s *Service) node(id NodeID) *node {
	return (*s.nodes.Load())[id]
}

func (s *Service) snapshotNodes() map[NodeID]*node {
	return *s.nodes.Load()
}

func (s *Service) nodeByNum(num uint64) NodeID {
	for id, n := range s.snapshotNodes() {
		if n.nodeNum() == num {
			return id
		}
	}
	return noNode
}

// expireLoop drops validation jobs that never got a verdict.
func (s *Service) expireLoop(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.ProbeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for _, id := range s.ledger.Expire(time.Now()) {
				s.notifyLedgerChange(id)
			}
		}
	}
}
