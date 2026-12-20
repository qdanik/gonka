package mlnodelink

import (
	"context"
	"fmt"
	"sort"
	"time"

	"decentralized-api/mlnodelink/mlnodeapi"
	"decentralized-api/observability"
)

// ValidationJob is one validation request for an ML node.
type ValidationJob struct {
	Key     JobKey
	Request mlnodeapi.PoCGenerateRequestV2
}

// DispatchValidation sends a validation job to node. The job is in the ledger before the request leaves, so a verdict that overtakes the response still finds it; a failed request takes it out again.
// A failed dispatch says nothing about the node's health; the probes judge that.
func (s *Service) DispatchValidation(ctx context.Context, node NodeID, job ValidationJob) error {
	target := s.node(node)
	if target == nil {
		return fmt.Errorf("unknown ML node %q", node)
	}
	job.Request.NodeId = int(target.nodeNum())
	if !s.recordDispatched(job.Key, node, target) {
		return fmt.Errorf("ML node %q is not validating", node)
	}
	s.ledgerChanged(node)
	callCtx, cancel := context.WithTimeout(ctx, validationDispatchTimeout)
	defer cancel()
	if _, err := target.currentClient().PoCGenerate(callCtx, job.Request); err != nil {
		s.ledger.Answered(job.Key, node)
		s.ledgerChanged(node)
		return fmt.Errorf("dispatch validation to %s: %w", node, err)
	}
	if s.node(node) != target {
		return fmt.Errorf("ML node %q was removed while the validation job was dispatched", node)
	}
	return nil
}

// recordDispatched enters the job in the ledger unless target is no longer the registered node of that id or no longer validates.
// Upsert and Remove hold the service mutex while they drop a node's jobs, so neither can leave an entry behind.
func (s *Service) recordDispatched(key JobKey, node NodeID, target *node) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.node(node) != target || !target.validating() {
		return false
	}
	s.ledger.Dispatched(key, node, time.Now())
	return true
}

// RecordVerdict releases the validation job a verdict callback answers.
// The verdict names its executor by node_id when non-zero; model comes from the callback route.
func (s *Service) RecordVerdict(model string, verdict mlnodeapi.ValidatedResultV2) {
	key := JobKey{Stage: verdict.BlockHeight, Model: model, Validatee: verdict.PublicKey}
	var executor NodeID
	if uint64(verdict.NodeId) != noNodeNum {
		if executor = s.nodeByNum(uint64(verdict.NodeId)); executor == noNode {
			return
		}
	}
	owner, answered := s.ledger.Answered(key, executor)
	if !answered {
		return
	}
	s.ledgerChanged(owner)
}

// ValidationExecutors lists the nodes fit to receive validation jobs for model: validation is their desired mode and the stage's PoC stop is done.
func (s *Service) ValidationExecutors(model string) []NodeID {
	var executors []NodeID
	now := time.Now()
	for id, candidate := range s.snapshotNodes() {
		status := candidate.status(now)
		if status.Desired == ModePoCValidate && status.Converged && status.healthRoutable() && candidate.deploysModel(model) {
			executors = append(executors, id)
		}
	}
	sort.Slice(executors, func(i, j int) bool { return executors[i] < executors[j] })
	return executors
}

// ledgerChanged publishes the outstanding count of a node whose jobs changed, re-evaluates the node and reports when it drained.
func (s *Service) ledgerChanged(id NodeID) {
	target, outstanding := s.publishOutstanding(id)
	if target == nil {
		return
	}
	if outstanding == 0 {
		target.refresh(EventValidationDrained)
		return
	}
	target.refresh()
}

// publishOutstanding sets the node's gauge under the service mutex, so it cannot outlive Remove or overwrite the zero a mode exit sets.
func (s *Service) publishOutstanding(id NodeID) (*node, int) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	target := s.node(id)
	if target == nil {
		return nil, 0
	}
	outstanding := s.ledger.Outstanding(id, time.Now())
	observability.SetMLNodeValidationOutstanding(string(id), outstanding)
	return target, outstanding
}
