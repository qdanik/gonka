package mlnodelink

import (
	"context"
	"fmt"
	"sort"
	"time"

	"decentralized-api/mlnodelink/mlnodeapi"
)

// ValidationJob is one validation request for an ML node.
type ValidationJob struct {
	Key     JobKey
	Request mlnodeapi.PoCGenerateRequestV2
}

// DispatchValidation sends a validation job to node. The job enters the ledger only once the ML node has accepted it and only if node is still registered.
// A failed dispatch says nothing about the node's health; the probes judge that.
func (s *Service) DispatchValidation(ctx context.Context, node NodeID, job ValidationJob) error {
	target := s.node(node)
	if target == nil {
		return fmt.Errorf("unknown ML node %q", node)
	}
	callCtx, cancel := context.WithTimeout(ctx, validationDispatchTimeout)
	defer cancel()
	if _, err := target.currentClient().PoCGenerate(callCtx, job.Request); err != nil {
		return fmt.Errorf("dispatch validation to %s: %w", node, err)
	}
	if !s.recordDispatched(job.Key, node, target) {
		return fmt.Errorf("ML node %q was removed while the validation job was dispatched", node)
	}
	target.refresh()
	return nil
}

// recordDispatched enters the job in the ledger unless target is no longer the registered node of that id.
// Remove holds the service mutex while it drops the node's jobs, so a removed node can never leave an entry behind.
func (s *Service) recordDispatched(key JobKey, node NodeID, target *node) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.node(node) != target {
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
	s.notifyLedgerChange(owner)
}

// ForgetValidationStage clears the ledger of a stage, which releases the caps its lost jobs still hold.
func (s *Service) ForgetValidationStage(stage int64) {
	for _, id := range s.ledger.Forget(stage) {
		s.notifyLedgerChange(id)
	}
}

// ValidationExecutors lists the nodes fit to receive validation jobs for model now.
func (s *Service) ValidationExecutors(model string) []NodeID {
	var executors []NodeID
	now := time.Now()
	for id, candidate := range s.snapshotNodes() {
		status := candidate.status(now)
		if status.Desired == ModePoCValidate && status.Observed == ModeInference && status.healthRoutable() && candidate.deploysModel(model) {
			executors = append(executors, id)
		}
	}
	sort.Slice(executors, func(i, j int) bool { return executors[i] < executors[j] })
	return executors
}

// notifyLedgerChange re-evaluates a node whose outstanding count changed and reports when it drained.
func (s *Service) notifyLedgerChange(id NodeID) {
	target := s.node(id)
	if target == nil {
		return
	}
	if s.ledger.Outstanding(id, time.Now()) == 0 {
		target.refresh(EventValidationDrained)
		return
	}
	target.refresh()
}
