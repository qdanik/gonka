package checks

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"devshard/cmd/gateway/store"
	"devshard/host"
	"devshard/transport"
	"devshard/types"
)

func finished(state store.CheckState) bool {
	return state != store.CheckWaiting && state != store.CheckVoteOpen
}

func voted(state store.CheckState) bool {
	return slices.Contains([]store.CheckState{store.CheckVoteOpen, store.CheckInvalidated, store.CheckValidatedByVote, store.CheckVoteUnresolved}, state)
}

func foundInvalid(before, after store.RequestedCheck) bool {
	return before.State != store.CheckValid && !voted(before.State) && voted(after.State) && after.Host != noHost
}

func findRecord(session Session, nonce uint64) (record types.InferenceRecord, sealed, found bool) {
	if record, live := session.Inference(nonce); live {
		return record, false, true
	}
	record, sealed = session.SealedInference(nonce)
	return record, sealed, sealed
}

func verdictDeadline(record types.InferenceRecord, config types.SessionConfig, now time.Time) time.Time {
	confirmedAt := now
	if record.ConfirmedAt > 0 {
		confirmedAt = time.Unix(max(record.ConfirmedAt, record.StartedAt), 0)
	}
	return confirmedAt.Add(time.Duration(config.ExecutionTimeout+int64(config.InferenceSealGraceSeconds)) * time.Second)
}

func slotIndex(group []types.SlotAssignment, slot uint32) int {
	return slices.IndexFunc(group, func(assigned types.SlotAssignment) bool { return assigned.SlotID == slot })
}

func addressIndex(group []types.SlotAssignment, address string) int {
	return slices.IndexFunc(group, func(assigned types.SlotAssignment) bool { return assigned.ValidatorAddress == address })
}

func participantOf(session Session, group []types.SlotAssignment, slot uint32) string {
	index, keys := slotIndex(group, slot), session.HostParticipantKeyList()
	if index < 0 || index >= len(keys) {
		return noHost
	}
	return keys[index]
}

func hasValidated(group []types.SlotAssignment, record types.InferenceRecord, address string) bool {
	return slices.ContainsFunc(group, func(assigned types.SlotAssignment) bool {
		return assigned.ValidatorAddress == address && record.ValidatedBy.IsSet(assigned.SlotID)
	})
}

func checkedBy(group []types.SlotAssignment, record types.InferenceRecord, check store.RequestedCheck) string {
	for _, assigned := range group {
		_, answered := check.HostAnswers[assigned.ValidatorAddress]
		if (answered || assigned.ValidatorAddress == check.Host) && record.ValidatedBy.IsSet(assigned.SlotID) {
			return assigned.ValidatorAddress
		}
	}
	return noHost
}

func openRound(check *store.RequestedCheck, group []types.SlotAssignment, record types.InferenceRecord) {
	confirmed := check.State == store.CheckValid
	maps.DeleteFunc(check.HostAnswers, func(address, answer string) bool {
		return !tookTheCheck(answer) || (confirmed && hasValidated(group, record, address))
	})
	check.Host, check.SilentCalls = noHost, 0
	check.State, check.Reason = store.CheckWaiting, store.CheckNoteNone
	check.Requests++
}

func tookTheCheck(answer string) bool {
	return answer == answerTaken || answer == answerCannotCheck || answer == answerSilent
}

func verdictPending(check *store.RequestedCheck) bool {
	return slices.Contains(slices.Collect(maps.Values(check.HostAnswers)), answerTaken)
}

func closeUndecided(check *store.RequestedCheck, note store.CheckNote) {
	for _, answer := range check.HostAnswers {
		if tookTheCheck(answer) {
			check.State, check.Reason = store.CheckNoResult, store.CheckNoteNone
			return
		}
	}
	if check.Reason == store.CheckNoteExecutorUnreachable {
		note = store.CheckNoteExecutorUnreachable
	}
	check.State, check.Reason = store.CheckNotChecked, note
}

func closeWithoutRecord(check *store.RequestedCheck) {
	check.Final = true
	switch check.State {
	case store.CheckVoteOpen:
		check.State, check.Reason = store.CheckVoteUnresolved, store.CheckNoteEscrowClosed
	case store.CheckWaiting:
		closeUndecided(check, store.CheckNoteEscrowClosed)
	}
}

func (s *Service) judge(session Session, check *store.RequestedCheck) (record types.InferenceRecord, group []types.SlotAssignment, checkable bool) {
	record, sealed, found := findRecord(session, check.Nonce)
	escrow := session.SnapshotStateNoInferences()
	settled := sealed || escrow.Phase == types.PhaseSettlement
	if !found {
		if settled {
			closeWithoutRecord(check)
		}
		return record, escrow.Group, false
	}
	check.VotesValid, check.VotesInvalid, check.VoteThreshold = record.VotesValid, record.VotesInvalid, session.VoteThreshold()
	check.Final = settled
	checker := checkedBy(escrow.Group, record, *check)
	switch record.Status {
	case types.StatusChallenged:
		check.State, check.Reason, check.Host = store.CheckVoteOpen, store.CheckNoteNone, checker
		if settled {
			check.State = store.CheckVoteUnresolved
		}
	case types.StatusInvalidated:
		check.State, check.Reason, check.Host, check.Final = store.CheckInvalidated, store.CheckNoteNone, checker, true
	case types.StatusValidated:
		check.State, check.Reason, check.Host, check.Final = store.CheckValidatedByVote, store.CheckNoteNone, checker, true
	case types.StatusTimedOut:
		check.State, check.Reason, check.Final = store.CheckNotChecked, store.CheckNoteNotFinished, true
	case types.StatusFinished:
		if checker != noHost {
			check.State, check.Reason, check.Host = store.CheckValid, store.CheckNoteNone, checker
			return record, escrow.Group, false
		}
		if settled && check.State == store.CheckWaiting {
			closeUndecided(check, store.CheckNoteTooLate)
		}
	}
	return record, escrow.Group, !settled && record.Status == types.StatusFinished && escrow.Phase == types.PhaseActive
}

func (s *Service) advance(ctx context.Context, session Session, check store.RequestedCheck, reachable map[string]bool) {
	before := check
	check.HostAnswers = maps.Clone(check.HostAnswers)
	record, group, checkable := s.judge(session, &check)
	if check.State == store.CheckWaiting {
		switch {
		case !s.deps.Now().Before(check.Deadline):
			closeUndecided(&check, store.CheckNoteTooLate)
		case checkable:
			s.ask(ctx, session, group, record, before, &check, reachable)
		}
	}
	s.save(ctx, before, check)
}

func (s *Service) ask(ctx context.Context, session Session, group []types.SlotAssignment, record types.InferenceRecord, before store.RequestedCheck, check *store.RequestedCheck, reachable map[string]bool) {
	executor := group[slotIndex(group, record.ExecutorSlot)].ValidatorAddress
	for {
		if check.Host == noHost {
			if !reachable[executor] && s.deps.Now().Before(check.RequestedAt.Add(executorWait)) {
				check.Reason = store.CheckNoteExecutorUnreachable
				return
			}
			check.Reason = store.CheckNoteNone
			next := nextHost(group, executor, record, check.HostAnswers)
			if next == noHost {
				if !verdictPending(check) {
					check.State = store.CheckNoHostCouldCheck
				}
				return
			}
			check.Host, check.HostSince, check.SilentCalls = next, s.deps.Now(), 0
			// Saved before the call, so a restart repeats it to the same host instead of asking a second one.
			s.save(ctx, before, *check)
		}
		answer, err := call(ctx, session, addressIndex(group, check.Host), check.Nonce)
		if ctx.Err() != nil {
			return
		}
		if !recordAnswer(check, answer, err, s.deps.Now(), verdictWaitFor(record)) {
			return
		}
		if answer == host.CheckAnswerTooLate && !verdictPending(check) {
			closeUndecided(check, store.CheckNoteTooLate)
			return
		}
		check.Host = noHost
	}
}

func call(ctx context.Context, session Session, hostIdx int, nonce uint64) (host.CheckAnswer, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	return session.RequestCheck(ctx, hostIdx, nonce)
}

func nextHost(group []types.SlotAssignment, executor string, record types.InferenceRecord, answers map[string]string) string {
	for _, address := range host.RequestedCheckOwners(group, executor) {
		if _, asked := answers[address]; !asked && !hasValidated(group, record, address) {
			return address
		}
	}
	return noHost
}

func verdictWaitFor(record types.InferenceRecord) time.Duration {
	isVideo := record.InputTokens == 0 && record.OutputTokens > 0
	if isVideo {
		return videoVerdictWait
	}
	return verdictWait
}

func recordAnswer(check *store.RequestedCheck, answer host.CheckAnswer, err error, now time.Time, wait time.Duration) (done bool) {
	switch {
	case errors.Is(err, transport.ErrRequestCheckUnsupported):
		check.HostAnswers[check.Host] = answerUnsupported
		return true
	case err != nil:
		check.SilentCalls++
		check.HostAnswers[check.Host] = answerSilent
		return check.SilentCalls >= silentCallsPerHost
	case answer == host.CheckAnswerTaken, answer == host.CheckAnswerAlreadyChecked:
		check.SilentCalls = 0
		check.HostAnswers[check.Host] = answerTaken
		return !now.Before(check.HostSince.Add(wait))
	case check.HostAnswers[check.Host] == answerTaken:
		check.HostAnswers[check.Host] = answerCannotCheck
		return true
	default:
		check.HostAnswers[check.Host] = answer.String()
		return true
	}
}
