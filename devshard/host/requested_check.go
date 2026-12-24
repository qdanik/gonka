package host

import (
	"context"
	"slices"

	"devshard"
	"devshard/observability"
	"devshard/types"
)

// The group may take requestedCheckStart checks of one executor plus one per requestedCheckShareDivisor of its finished answers. See devshard/docs/attacks.md, "Requested checks".
const (
	requestedCheckStart             = 3
	requestedCheckShareDivisor      = 4
	requestedCheckStartGraceDivisor = 2
	requestedCheckNonceMargin       = 32
	requestedCheckEndedMemory       = 256
)

// CheckAnswer is a host's reply to a request to check one finished inference. Values match rpcpb.CheckAnswer.
type CheckAnswer int32

const (
	CheckAnswerUnspecified CheckAnswer = iota
	CheckAnswerTaken
	CheckAnswerAlreadyChecked
	CheckAnswerNotFinished
	CheckAnswerTooLate
	CheckAnswerQuota
	CheckAnswerNoCredit
	CheckAnswerOwnAnswer
	CheckAnswerCannotCheck
	CheckAnswerUnavailable
)

// String returns the metric and log label of the answer.
func (a CheckAnswer) String() string {
	switch a {
	case CheckAnswerTaken:
		return "taken"
	case CheckAnswerAlreadyChecked:
		return "already_checked"
	case CheckAnswerNotFinished:
		return "not_finished"
	case CheckAnswerTooLate:
		return "too_late"
	case CheckAnswerQuota:
		return "quota"
	case CheckAnswerNoCredit:
		return "no_credit"
	case CheckAnswerOwnAnswer:
		return "own_answer"
	case CheckAnswerCannotCheck:
		return "cannot_check"
	case CheckAnswerUnavailable:
		return "unavailable"
	default:
		return "unspecified"
	}
}

// requestedCheckCount is what one executor's quota is computed from. It lives in memory, so a restart starts both counts at zero.
type requestedCheckCount struct {
	finished uint64
	taken    uint64
}

// requestedCheckFacts is everything decideRequestedCheck looks at.
type requestedCheckFacts struct {
	record         *types.InferenceRecord
	ownAnswer      bool
	alreadyChecked bool
	endedUnjudged  bool
	window         requestedCheckWindow
	hasCredit      bool
	taken          uint64
	allowance      uint64
}

// decideRequestedCheck returns CheckAnswerTaken, or the first rule that refuses the check.
func decideRequestedCheck(f requestedCheckFacts) CheckAnswer {
	switch {
	case f.record == nil || f.record.Status != types.StatusFinished:
		return CheckAnswerNotFinished
	case f.ownAnswer:
		return CheckAnswerOwnAnswer
	case f.alreadyChecked:
		return CheckAnswerAlreadyChecked
	case f.endedUnjudged:
		return CheckAnswerCannotCheck
	case !f.window.open(f.record):
		return CheckAnswerTooLate
	case !f.hasCredit:
		return CheckAnswerNoCredit
	case f.taken >= f.allowance:
		return CheckAnswerQuota
	default:
		return CheckAnswerTaken
	}
}

// requestedCheckWindow is the session state that decides whether a check can still start.
type requestedCheckWindow struct {
	Phase          types.SessionPhase
	Config         types.SessionConfig
	StateClock     int64
	LatestNonce    uint64
	MaxActiveNonce uint64
}

// open reports whether a check of record may start. It leaves half of the seal grace and some nonces for the check and the vote. The time counts from the start when the confirmation is dated before it.
func (w requestedCheckWindow) open(record *types.InferenceRecord) bool {
	deadline := max(record.ConfirmedAt, record.StartedAt) + w.Config.ExecutionTimeout + int64(w.Config.InferenceSealGraceSeconds)/requestedCheckStartGraceDivisor
	return w.Phase == types.PhaseActive &&
		w.LatestNonce+requestedCheckNonceMargin <= w.MaxActiveNonce &&
		w.StateClock <= deadline
}

// requestedCheckAllowance is how many of executor's answers checker may check on request after finished of them. The allowances of all other addresses add up to requestedCheckStart + finished/requestedCheckShareDivisor.
func requestedCheckAllowance(group []types.SlotAssignment, executor, checker string, finished uint64) uint64 {
	owners := RequestedCheckOwners(group, executor)
	if len(owners) == 0 {
		return 0
	}
	total := requestedCheckStart + finished/requestedCheckShareDivisor
	rounds, rest := total/uint64(len(owners)), total%uint64(len(owners))
	var allowance uint64
	for i, owner := range owners {
		if owner != checker {
			continue
		}
		allowance += rounds
		if uint64(i) < rest {
			allowance++
		}
	}
	return allowance
}

// RequestedCheckOwners lists the owner of each slot that is not executor's: every address's first slot, then every second slot, and so on, walking the group from executor's first slot. Check j belongs to entry j modulo the length, so the first checks go to different addresses.
func RequestedCheckOwners(group []types.SlotAssignment, executor string) []string {
	start := 0
	for i, slot := range group {
		if slot.ValidatorAddress == executor {
			start = i
			break
		}
	}
	var rounds [][]string
	seen := make(map[string]int)
	for i := range group {
		addr := group[(start+i)%len(group)].ValidatorAddress
		if addr == executor {
			continue
		}
		round := seen[addr]
		seen[addr]++
		if round == len(rounds) {
			rounds = append(rounds, nil)
		}
		rounds[round] = append(rounds[round], addr)
	}
	return slices.Concat(rounds...)
}

// RequestCheck decides whether this host checks a finished inference of another executor and, if so, queues it like any other validation. CheckAnswerTaken promises an attempt, not a result: the same call sent again answers CheckAnswerAlreadyChecked until the attempt ends, and CheckAnswerCannotCheck if it ended without a verdict. A repeated call never counts toward the quota.
func (h *Host) RequestCheck(inferenceID uint64) CheckAnswer {
	job, answer := h.takeRequestedCheck(inferenceID)
	if answer == CheckAnswerTaken && !h.enqueueValidation(job) {
		h.mu.Lock()
		h.requestedCheckCountLocked(job.executorAddress).taken--
		h.mu.Unlock()
		answer = CheckAnswerUnavailable
	}

	observability.IncRequestedCheck(answer.String())
	observability.Log(context.Background(), observability.LevelInfo, "requested check answered", observability.StageValidationPicked, observability.WhereHostValidationQueue, h.escrowID, "", nil,
		"inference_id", inferenceID,
		"executor_address", job.executorAddress,
		"check_answer", answer.String())
	return answer
}

// takeRequestedCheck decides on a check and, when it is taken, marks it in flight and counts it. The job is empty for an inference that is not live.
func (h *Host) takeRequestedCheck(inferenceID uint64) (validateJob, CheckAnswer) {
	h.mu.Lock()
	defer h.mu.Unlock()
	rec, live := h.sm.GetInference(inferenceID)
	if !live {
		return validateJob{}, CheckAnswerNotFinished
	}
	job := h.newValidateJob(inferenceID, &rec, validationFlowRequested)
	answer := decideRequestedCheck(h.requestedCheckFactsLocked(inferenceID, &rec))
	if answer == CheckAnswerTaken {
		h.validating[inferenceID] = struct{}{}
		h.requestedCheckCountLocked(job.executorAddress).taken++
	}
	return job, answer
}

// rememberEndedCheckLocked keeps a requested check that ended without a verdict, dropping the oldest when the memory is full. Caller holds h.mu.
func (h *Host) rememberEndedCheckLocked(inferenceID uint64) {
	if len(h.requestedChecksEnded) == requestedCheckEndedMemory {
		h.requestedChecksEnded = slices.Delete(h.requestedChecksEnded, 0, 1)
	}
	h.requestedChecksEnded = append(h.requestedChecksEnded, inferenceID)
}

// requestedCheckFactsLocked gathers the facts for one live record. Caller holds h.mu.
func (h *Host) requestedCheckFactsLocked(inferenceID uint64, rec *types.InferenceRecord) requestedCheckFacts {
	executor := h.slotToAddr[rec.ExecutorSlot]
	checker := h.slotToAddr[h.sortedSlots[0]]
	_, inFlight := h.validating[inferenceID]
	recorded := slices.ContainsFunc(h.addrToSlots[checker], rec.ValidatedBy.IsSet)
	count := h.requestedCheckCountLocked(executor)
	until, held := h.validationCooldown[inferenceID]
	return requestedCheckFacts{
		record:         rec,
		ownAnswer:      executor == checker,
		alreadyChecked: recorded || inFlight || h.hasMempoolValidationOrVote(inferenceID),
		endedUnjudged:  slices.Contains(h.requestedChecksEnded, inferenceID) || (held && until.IsZero()),
		window: requestedCheckWindow{
			Phase:          h.sm.Phase(),
			Config:         h.sm.Config(),
			StateClock:     h.sm.AutoSealStateClock().Clock,
			LatestNonce:    h.sm.LatestNonce(),
			MaxActiveNonce: types.MaxActiveNonce(h.chainMaxNonce(), len(h.group)),
		},
		hasCredit: devshard.CanValidate(h.validator, rec.Model),
		taken:     count.taken,
		allowance: requestedCheckAllowance(h.group, executor, checker, count.finished),
	}
}

func (h *Host) requestedCheckCountLocked(executor string) *requestedCheckCount {
	count, ok := h.requestedChecks[executor]
	if !ok {
		count = &requestedCheckCount{}
		h.requestedChecks[executor] = count
	}
	return count
}

// countFinishedLocked adds the finished answers of an applied diff to their executors' quota. Every path that applies a diff to memory calls it once. Caller holds h.mu.
func (h *Host) countFinishedLocked(txs []*types.DevshardTx) {
	for _, tx := range txs {
		if fi := tx.GetFinishInference(); fi != nil {
			h.requestedCheckCountLocked(h.slotToAddr[fi.ExecutorSlot]).finished++
		}
	}
}
