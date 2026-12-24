// Package checks sends finished answers to another host for a check and follows each one to its verdict. See README.md.
package checks

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"devshard/cmd/gateway/internal/logkey"
	"devshard/cmd/gateway/store"
	"devshard/host"
	"devshard/logging"
	"devshard/types"
)

// Session is one escrow's session as a check uses it.
type Session interface {
	Inference(id uint64) (types.InferenceRecord, bool)
	SealedInference(id uint64) (types.InferenceRecord, bool)
	SnapshotStateNoInferences() types.EscrowState
	HostParticipantKeyList() []string
	VoteThreshold() uint32
	RequestCheck(ctx context.Context, hostIdx int, inferenceID uint64) (host.CheckAnswer, error)
	CollectVerdicts(ctx context.Context, inferenceIDs map[uint64]struct{}) (map[string]bool, error)
}

// Escrows holds a session open while a step uses it.
type Escrows interface {
	HoldSession(escrowID string) (Session, func(), bool)
}

// Store keeps the checks; *store.Store satisfies it.
type Store interface {
	SaveRequestedCheck(ctx context.Context, check store.RequestedCheck, knownRequests int64) (bool, error)
	FindRequestedCheck(ctx context.Context, escrowID string, nonce uint64) (store.RequestedCheck, bool, error)
	UnsettledRequestedChecks(ctx context.Context) ([]store.RequestedCheck, error)
	DeleteRequestedChecksBefore(ctx context.Context, cutoff time.Time) error
}

// Recorder counts finished checks; *metrics.RequestedCheckRecorder satisfies it.
type Recorder interface {
	CheckFinished(state store.CheckState)
	CheckInvalid(executor string)
}

// Narrator writes one line per finished check; *journal.Journal satisfies it.
type Narrator interface {
	RequestedCheckFinished(check store.RequestedCheck)
}

type Deps struct {
	Store     Store
	Escrows   Escrows
	Recorder  Recorder
	Narrator  Narrator
	Retention time.Duration
	Now       func() time.Time
}

// Service owns the requested checks. Its loop works from the stored rows, so a restart goes on where the last step ended.
type Service struct {
	deps       Deps
	requesting sync.Mutex
	stop       context.CancelFunc
	done       chan struct{}
}

func New(deps Deps) *Service { return &Service{deps: deps} }

func (s *Service) Find(ctx context.Context, escrowID string, nonce uint64) (store.RequestedCheck, bool, error) {
	return s.deps.Store.FindRequestedCheck(ctx, escrowID, nonce)
}

// Request opens a check, or opens it again after a result that another host may still overturn. A check that is running or final is returned as it is, and so is one that no host can take any more. A first request that late gets a closed row and counts nothing.
func (s *Service) Request(ctx context.Context, escrowID string, nonce uint64) (store.RequestedCheck, error) {
	s.requesting.Lock()
	defer s.requesting.Unlock()
	check, known, err := s.Find(ctx, escrowID, nonce)
	if err != nil {
		return store.RequestedCheck{}, err
	}
	if known && (check.Final || !finished(check.State)) {
		return check, nil
	}
	session, release, held := s.deps.Escrows.HoldSession(escrowID)
	if !held {
		return store.RequestedCheck{}, fmt.Errorf("%w: %s", ErrUnknownEscrow, escrowID)
	}
	defer release()
	record, sealed, found := findRecord(session, nonce)
	if !found {
		return store.RequestedCheck{}, fmt.Errorf("%w: escrow %s nonce %d", ErrUnknownAnswer, escrowID, nonce)
	}
	escrow := session.SnapshotStateNoInferences()
	now := s.deps.Now()
	deadline := verdictDeadline(record, escrow.Config, now)
	tooLate := sealed || escrow.Phase != types.PhaseActive || !now.Before(deadline)
	if known && tooLate {
		return check, nil
	}
	previousRequests := check.Requests
	if !known {
		check = store.RequestedCheck{
			EscrowID: escrowID, Nonce: nonce, HostAnswers: map[string]string{},
			Executor: participantOf(session, escrow.Group, record.ExecutorSlot),
		}
	}
	check.RequestedAt, check.UpdatedAt, check.Deadline = now, now, deadline
	if tooLate {
		s.closeLateRequest(session, &check)
	} else {
		openRound(&check, escrow.Group, record)
	}
	saved, err := s.deps.Store.SaveRequestedCheck(ctx, check, previousRequests)
	if err != nil {
		return store.RequestedCheck{}, err
	}
	if !saved {
		check, _, err = s.Find(ctx, escrowID, nonce)
	}
	return check, err
}

func (s *Service) closeLateRequest(session Session, check *store.RequestedCheck) {
	check.State = store.CheckWaiting
	s.judge(session, check)
	if check.State == store.CheckWaiting {
		closeUndecided(check, store.CheckNoteTooLate)
	}
}

// Start runs a step every stepInterval until ctx ends or Stop is called.
func (s *Service) Start(ctx context.Context) {
	loopCtx, stop := context.WithCancel(ctx)
	s.stop, s.done = stop, make(chan struct{})
	go func() {
		defer close(s.done)
		ticker := time.NewTicker(stepInterval)
		defer ticker.Stop()
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-ticker.C:
				s.step(loopCtx)
			}
		}
	}()
}

// Stop ends the loop and waits for the step in progress. It does nothing for a service that never started.
func (s *Service) Stop() {
	if s == nil || s.stop == nil {
		return
	}
	s.stop()
	<-s.done
}

func (s *Service) step(ctx context.Context) {
	checks, err := s.deps.Store.UnsettledRequestedChecks(ctx)
	if err != nil {
		logging.Error("requested checks not read", logkey.Subsystem, "checks", logkey.Error, err)
		return
	}
	byEscrow := make(map[string][]store.RequestedCheck)
	for _, check := range checks {
		byEscrow[check.EscrowID] = append(byEscrow[check.EscrowID], check)
	}
	var running errgroup.Group
	running.SetLimit(concurrentEscrows)
	for escrowID, ofEscrow := range byEscrow {
		running.Go(func() error {
			s.stepEscrow(ctx, escrowID, ofEscrow)
			return nil
		})
	}
	_ = running.Wait()
	if err := s.deps.Store.DeleteRequestedChecksBefore(ctx, s.deps.Now().Add(-s.deps.Retention)); err != nil {
		logging.Error("old requested checks not deleted", logkey.Subsystem, "checks", logkey.Error, err)
	}
}

func (s *Service) stepEscrow(ctx context.Context, escrowID string, checks []store.RequestedCheck) {
	ctx, cancel := context.WithTimeout(ctx, stepTimeout)
	defer cancel()
	session, release, held := s.deps.Escrows.HoldSession(escrowID)
	if !held {
		s.closeOverdue(ctx, checks)
		return
	}
	defer release()
	now := s.deps.Now()
	followed := make(map[uint64]struct{})
	for _, check := range checks {
		if !finished(check.State) && now.Before(check.Deadline) {
			followed[check.Nonce] = struct{}{}
		}
	}
	var reachable map[string]bool
	if len(followed) > 0 && session.SnapshotStateNoInferences().Phase == types.PhaseActive {
		var err error
		if reachable, err = session.CollectVerdicts(ctx, followed); err != nil {
			logging.Warn("verdicts of requested checks not collected", logkey.Subsystem, "checks", logkey.Escrow, escrowID, logkey.Error, err)
		}
	}
	var advancing errgroup.Group
	advancing.SetLimit(checksAtOnce)
	for _, check := range checks {
		advancing.Go(func() error {
			s.advance(ctx, session, check, reachable)
			return nil
		})
	}
	_ = advancing.Wait()
}

func (s *Service) closeOverdue(ctx context.Context, checks []store.RequestedCheck) {
	for _, check := range checks {
		if check.State != store.CheckWaiting || s.deps.Now().Before(check.Deadline) {
			continue
		}
		before := check
		closeUndecided(&check, store.CheckNoteEscrowClosed)
		s.save(ctx, before, check)
	}
}

// EscrowClosing takes the last look at an escrow's checks. The registry calls it when an escrow leaves routing and again once finalize has settled every record; only the second call decides.
func (s *Service) EscrowClosing(escrowID string, session Session) {
	if session.SnapshotStateNoInferences().Phase == types.PhaseActive {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), stepTimeout)
	defer cancel()
	checks, err := s.deps.Store.UnsettledRequestedChecks(ctx)
	if err != nil {
		logging.Error("requested checks not read", logkey.Subsystem, "checks", logkey.Escrow, escrowID, logkey.Error, err)
		return
	}
	checks = slices.DeleteFunc(checks, func(check store.RequestedCheck) bool { return check.EscrowID != escrowID })
	for _, check := range checks {
		before := check
		s.judge(session, &check)
		s.save(ctx, before, check)
	}
}

func (s *Service) save(ctx context.Context, before, after store.RequestedCheck) {
	if reflect.DeepEqual(before, after) {
		return
	}
	// The end of a step or a stop must not lose what the step learned.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), saveTimeout)
	defer cancel()
	after.UpdatedAt = s.deps.Now()
	saved, err := s.deps.Store.SaveRequestedCheck(ctx, after, before.Requests)
	if err != nil {
		logging.Error("requested check not saved", logkey.Subsystem, "checks", logkey.Escrow, after.EscrowID, logkey.Nonce, after.Nonce, logkey.Error, err)
		return
	}
	if !saved {
		return
	}
	if after.State != before.State && finished(after.State) {
		s.deps.Recorder.CheckFinished(after.State)
		s.deps.Narrator.RequestedCheckFinished(after)
	}
	if foundInvalid(before, after) {
		s.deps.Recorder.CheckInvalid(after.Executor)
	}
}
