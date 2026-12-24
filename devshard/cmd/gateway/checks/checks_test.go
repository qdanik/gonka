package checks

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"devshard/cmd/gateway/store"
	"devshard/host"
	"devshard/transport"
	"devshard/types"
)

const (
	testEscrow   = "7"
	testNonce    = uint64(40)
	testExecutor = "A"
	testClient   = "client-key-id"
)

var (
	errNoReply = errors.New("connection refused")
	testStart  = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
)

type reply struct {
	answer host.CheckAnswer
	err    error
}

type scriptedSession struct {
	mu          sync.Mutex
	group       []types.SlotAssignment
	phase       types.SessionPhase
	records     map[uint64]types.InferenceRecord
	sealed      map[uint64]types.InferenceRecord
	replies     map[string][]reply
	unreachable map[string]bool
	hangs       string
	takesFor    time.Duration
	onCall      func()
	asked       []string
	collected   int
}

func (s *scriptedSession) Inference(id uint64) (types.InferenceRecord, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, found := s.records[id]
	return record, found
}

func (s *scriptedSession) SealedInference(id uint64) (types.InferenceRecord, bool) {
	record, found := s.sealed[id]
	return record, found
}

func (s *scriptedSession) SnapshotStateNoInferences() types.EscrowState {
	return types.EscrowState{Group: s.group, Phase: s.phase, Config: types.SessionConfig{ExecutionTimeout: 1200, InferenceSealGraceSeconds: 3600}}
}

func (s *scriptedSession) HostParticipantKeyList() []string {
	keys := make([]string, len(s.group))
	for i, slot := range s.group {
		keys[i] = "participant-" + slot.ValidatorAddress
	}
	return keys
}

func (s *scriptedSession) VoteThreshold() uint32 { return uint32(len(s.group)) / 2 }

func (s *scriptedSession) RequestCheck(ctx context.Context, hostIdx int, _ uint64) (host.CheckAnswer, error) {
	address := s.group[hostIdx].ValidatorAddress
	s.mu.Lock()
	s.asked = append(s.asked, address)
	onCall := s.onCall
	s.mu.Unlock()
	if onCall != nil {
		onCall()
	}
	if address == s.hangs {
		wait, cancel := context.WithTimeout(ctx, s.takesFor)
		defer cancel()
		<-wait.Done()
		if ctx.Err() != nil {
			return host.CheckAnswerUnspecified, ctx.Err()
		}
		return host.CheckAnswerTaken, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	script := s.replies[address]
	if len(script) == 0 {
		return host.CheckAnswerTaken, nil
	}
	if len(script) > 1 {
		s.replies[address] = script[1:]
	}
	return script[0].answer, script[0].err
}

func (s *scriptedSession) CollectVerdicts(context.Context, map[uint64]struct{}) (map[string]bool, error) {
	s.collected++
	answered := make(map[string]bool)
	for _, slot := range s.group {
		answered[slot.ValidatorAddress] = !s.unreachable[slot.ValidatorAddress]
	}
	return answered, nil
}

func (s *scriptedSession) change(edit func(record *types.InferenceRecord)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record := s.records[testNonce]
	edit(&record)
	s.records[testNonce] = record
}

func (s *scriptedSession) validatedBy(address string) {
	s.change(func(record *types.InferenceRecord) {
		record.ValidatedBy.Set(s.group[addressIndex(s.group, address)].SlotID)
	})
}

func (s *scriptedSession) seal() {
	s.sealed = map[uint64]types.InferenceRecord{testNonce: s.records[testNonce]}
	delete(s.records, testNonce)
}

type rig struct {
	*Service
	t        *testing.T
	session  *scriptedSession
	store    *store.Store
	now      time.Time
	gone     bool
	finished []string
	invalid  []string
	lines    []store.RequestedCheck
}

func (r *rig) HoldSession(escrowID string) (Session, func(), bool) {
	return r.session, func() {}, !r.gone && escrowID == testEscrow
}
func (r *rig) CheckFinished(state store.CheckState, askedBy string) {
	r.finished = append(r.finished, string(state)+" "+askedBy)
}
func (r *rig) CheckInvalid(executor string)                      { r.invalid = append(r.invalid, executor) }
func (r *rig) RequestedCheckFinished(check store.RequestedCheck) { r.lines = append(r.lines, check) }

func (r *rig) restart() {
	r.Service = New(Deps{Store: r.store, Escrows: r, Recorder: r, Narrator: r, Retention: 24 * time.Hour, Now: func() time.Time { return r.now }})
}

func newRig(t *testing.T, addresses ...string) *rig {
	t.Helper()
	opened, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open() = %v, want nil", err)
	}
	t.Cleanup(func() { _ = opened.Close() })
	session := &scriptedSession{phase: types.PhaseActive, replies: map[string][]reply{}, unreachable: map[string]bool{}}
	for i, address := range addresses {
		session.group = append(session.group, types.SlotAssignment{SlotID: uint32(i), ValidatorAddress: address})
	}
	session.records = map[uint64]types.InferenceRecord{testNonce: {
		Status: types.StatusFinished, ConfirmedAt: testStart.Unix(),
		ExecutorSlot: uint32(slices.Index(addresses, testExecutor)),
	}}
	r := &rig{t: t, session: session, store: opened, now: testStart}
	r.restart()
	return r
}

func (r *rig) request(clientKeyID string) store.RequestedCheck {
	r.t.Helper()
	check, err := r.Request(r.t.Context(), Order{EscrowID: testEscrow, Nonce: testNonce, ClientKeyID: clientKeyID})
	if err != nil {
		r.t.Fatalf("Request() = %v, want nil", err)
	}
	return check
}

func (r *rig) stepTimes(count int) {
	for range count {
		r.now = r.now.Add(stepInterval)
		r.step(r.t.Context())
	}
}

func (r *rig) recordServed(index int) {
	r.t.Helper()
	ledger, err := r.store.NewLedger(store.Retention{MaxAge: 24 * time.Hour, MaxRows: 100}, func() time.Time { return r.now })
	if err != nil {
		r.t.Fatalf("NewLedger() = %v, want nil", err)
	}
	ledger.Record(store.RequestRecord{
		RequestID: strconv.Itoa(index), EscrowID: testEscrow, APIKeyID: testClient, Outcome: store.RequestSettled,
		WinnerNonce: uint64(index + 1), WinnerParticipant: "participant-" + testExecutor, CompletedAt: r.now,
	})
	if err := ledger.Close(); err != nil {
		r.t.Fatalf("Ledger.Close() = %v, want nil", err)
	}
}

func (r *rig) expectState(state store.CheckState, reason store.CheckNote) store.RequestedCheck {
	r.t.Helper()
	check, found, err := r.Find(r.t.Context(), testEscrow, testNonce)
	if err != nil || !found {
		r.t.Fatalf("Find() = found %v, error %v, want a stored check", found, err)
	}
	if check.State != state || check.Reason != reason {
		r.t.Fatalf("check is %q with reason %q, want %q with %q", check.State, check.Reason, state, reason)
	}
	return check
}

func (r *rig) expectAsked(want ...string) {
	r.t.Helper()
	if !slices.Equal(r.session.asked, want) {
		r.t.Fatalf("asked hosts %v, want %v", r.session.asked, want)
	}
}

// Test flow:
//  1. Let the first host in the order give one kind of reply and the second one take the check.
//  2. Request a check and run two steps.
//  3. Expect the second host asked after exactly the calls that kind of reply is worth.
func TestTheNextHostIsAsked(t *testing.T) {
	cases := map[string]struct {
		first []reply
		want  []string
	}{
		"after its quota is used up":            {first: []reply{{answer: host.CheckAnswerQuota}}, want: []string{"B", "C", "C"}},
		"after another refusal":                 {first: []reply{{answer: host.CheckAnswerNoCredit}}, want: []string{"B", "C", "C"}},
		"past a host from before the call":      {first: []reply{{err: transport.ErrRequestCheckUnsupported}}, want: []string{"B", "C", "C"}},
		"after two silent calls":                {first: []reply{{err: errNoReply}}, want: []string{"B", "B", "C"}},
		"not after one silent call":             {first: []reply{{err: errNoReply}, {answer: host.CheckAnswerTaken}}, want: []string{"B", "B"}},
		"after a taken check without a verdict": {first: []reply{{answer: host.CheckAnswerTaken}, {answer: host.CheckAnswerCannotCheck}}, want: []string{"B", "B", "C"}},
	}
	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, "A", "B", "C")
			r.session.replies["B"] = test.first
			r.request(operatorKeyID)
			r.stepTimes(2)
			r.expectAsked(test.want...)
			r.expectState(store.CheckWaiting, store.CheckNoteNone)
		})
	}
}

// Test flow:
//  1. Request a check of an answer that every host takes and then cannot judge, as when a video fails its check and such a check gives no vote.
//  2. Run steps until every host was asked.
//  3. Expect each host called twice and the state that says no host could check.
func TestAnAnswerNoHostCanJudge(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	for _, address := range []string{"B", "C"} {
		r.session.replies[address] = []reply{{answer: host.CheckAnswerTaken}, {answer: host.CheckAnswerCannotCheck}}
	}
	r.request(operatorKeyID)
	r.stepTimes(4)
	r.expectAsked("B", "B", "C", "C")
	r.expectState(store.CheckNoHostCouldCheck, store.CheckNoteNone)
}

// Test flow:
//  1. Give the executor two of five slots and let every host refuse.
//  2. Request a check and run a step.
//  3. Expect every other address asked once, from the executor's first slot on, and the executor never.
//  4. Expect the state that says no host could check, which a fresh request may leave again.
func TestNoHostCouldCheck(t *testing.T) {
	r := newRig(t, "D", "A", "B", "A", "C")
	for _, address := range []string{"B", "C", "D"} {
		r.session.replies[address] = []reply{{answer: host.CheckAnswerQuota}}
	}
	r.request(operatorKeyID)
	r.stepTimes(1)
	r.expectAsked("B", "C", "D")
	r.expectState(store.CheckNoHostCouldCheck, store.CheckNoteNone)
	if !slices.Equal(r.finished, []string{"no_host_could_check operator"}) || len(r.lines) != 1 {
		t.Fatalf("recorded %v and %d journal lines, want one of each", r.finished, len(r.lines))
	}
	r.request(operatorKeyID)
	r.stepTimes(1)
	r.expectAsked("B", "C", "D", "B", "C", "D")
}

// Test flow:
//  1. Start the loop on a fake clock with a host that takes the check and then says it is still at it.
//  2. Pass four intervals and expect the same host called once in each.
//  3. Let its verdict appear, pass two more intervals and expect no further call.
func TestATakenCheckIsRepeatedUntilAVerdict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, "A", "B", "C")
		r.session.replies["B"] = []reply{{answer: host.CheckAnswerTaken}, {answer: host.CheckAnswerAlreadyChecked}}
		r.request(operatorKeyID)
		r.Start(t.Context())
		time.Sleep(4*stepInterval + time.Second)
		synctest.Wait()
		r.expectAsked("B", "B", "B", "B")
		r.session.validatedBy("B")
		time.Sleep(2 * stepInterval)
		synctest.Wait()
		r.Stop()
		r.expectAsked("B", "B", "B", "B")
		r.expectState(store.CheckValid, store.CheckNoteNone)
	})
}

// Test flow:
//  1. Let the asked host answer that it is too late, once at the first call and once after it took the check.
//  2. Run three steps.
//  3. Expect no other host asked, and "no result" only when a host had taken the check.
func TestTooLateEndsTheCheck(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.session.replies["B"] = []reply{{answer: host.CheckAnswerTooLate}}
	r.request(operatorKeyID)
	r.stepTimes(3)
	r.expectAsked("B")
	r.expectState(store.CheckNotChecked, store.CheckNoteTooLate)

	taken := newRig(t, "A", "B", "C")
	taken.session.replies["B"] = []reply{{answer: host.CheckAnswerTaken}, {answer: host.CheckAnswerTooLate}}
	taken.request(operatorKeyID)
	taken.stepTimes(3)
	taken.expectAsked("B", "B")
	taken.expectState(store.CheckNoResult, store.CheckNoteNone)
}

// Test flow:
//  1. Request a check that host B takes, and put the record into the state each row names.
//  2. Run a step and expect the verdict with its tallies.
//  3. Build a new service over the same store, take the session away, and expect the same verdict still readable.
func TestVerdictStatesSurviveARestart(t *testing.T) {
	cases := map[string]struct {
		change  func(session *scriptedSession)
		state   store.CheckState
		reason  store.CheckNote
		invalid []string
	}{
		"waiting":         {change: func(*scriptedSession) {}, state: store.CheckWaiting},
		"valid by a host": {change: func(session *scriptedSession) { session.validatedBy("B") }, state: store.CheckValid},
		"vote open": {change: func(session *scriptedSession) {
			session.validatedBy("B")
			session.change(func(record *types.InferenceRecord) { record.Status, record.VotesInvalid = types.StatusChallenged, 1 })
		}, state: store.CheckVoteOpen, invalid: []string{"participant-A"}},
		"invalidated and refunded": {change: func(session *scriptedSession) {
			session.validatedBy("B")
			session.change(func(record *types.InferenceRecord) { record.Status, record.VotesInvalid = types.StatusInvalidated, 2 })
			session.seal()
		}, state: store.CheckInvalidated, invalid: []string{"participant-A"}},
		"validated by the vote": {change: func(session *scriptedSession) {
			session.validatedBy("B")
			session.change(func(record *types.InferenceRecord) { record.Status, record.VotesValid = types.StatusValidated, 2 })
		}, state: store.CheckValidatedByVote, invalid: []string{"participant-A"}},
		"not enough votes when the escrow closed": {change: func(session *scriptedSession) {
			session.validatedBy("B")
			session.change(func(record *types.InferenceRecord) { record.Status, record.VotesInvalid = types.StatusChallenged, 1 })
			session.phase = types.PhaseSettlement
		}, state: store.CheckVoteUnresolved, invalid: []string{"participant-A"}},
		"never finished": {change: func(session *scriptedSession) {
			session.change(func(record *types.InferenceRecord) { record.Status = types.StatusTimedOut })
		}, state: store.CheckNotChecked, reason: store.CheckNoteNotFinished},
	}
	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, "A", "B", "C")
			r.request(operatorKeyID)
			r.stepTimes(1)
			test.change(r.session)
			r.stepTimes(2)
			before := r.expectState(test.state, test.reason)
			if !slices.Equal(r.invalid, test.invalid) {
				t.Fatalf("invalid results counted %v, want %v", r.invalid, test.invalid)
			}
			if record, _, found := findRecord(r.session, testNonce); found && (before.VotesInvalid != record.VotesInvalid || before.VotesValid != record.VotesValid) {
				t.Fatalf("check carries %d/%d votes, want %d/%d", before.VotesValid, before.VotesInvalid, record.VotesValid, record.VotesInvalid)
			}
			r.gone = true
			r.restart()
			r.stepTimes(1)
			r.expectState(test.state, test.reason)
		})
	}
}

// Test flow:
//  1. Let a host take the check, and restart the service.
//  2. Expect the next step to repeat the call to the same host, not to ask a second one.
//  3. Take the session away until after the deadline and expect "no result".
//  4. Let the drained escrow finalize later with the vote decided, and expect that verdict to replace it.
func TestARestartGoesOnWithTheSameHost(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.request(operatorKeyID)
	r.stepTimes(1)
	r.restart()
	r.stepTimes(1)
	r.expectAsked("B", "B")
	r.gone = true
	r.now = r.now.Add(2 * time.Hour)
	r.stepTimes(1)
	r.expectState(store.CheckNoResult, store.CheckNoteNone)
	r.session.validatedBy("B")
	r.session.change(func(record *types.InferenceRecord) { record.Status, record.VotesInvalid = types.StatusInvalidated, 2 })
	r.session.phase = types.PhaseSettlement
	r.EscrowClosing(testEscrow, r.session)
	if check := r.expectState(store.CheckInvalidated, store.CheckNoteNone); !check.Final || !slices.Equal(r.invalid, []string{"participant-A"}) {
		t.Fatalf("final %v with invalid results %v, want a final check counted once for the executor", check.Final, r.invalid)
	}
}

// Test flow:
//  1. Read a waiting check as a slow step would, and let finalize decide it meanwhile.
//  2. Save the old row with a change.
//  3. Expect the write refused and the final verdict still there.
func TestAFinalVerdictIsNotOverwritten(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	stale := r.request(operatorKeyID)
	r.session.change(func(record *types.InferenceRecord) { record.Status = types.StatusInvalidated })
	r.session.phase = types.PhaseSettlement
	r.EscrowClosing(testEscrow, r.session)
	changed := stale
	changed.Host = "B"
	r.save(t.Context(), stale, changed)
	r.expectState(store.CheckInvalidated, store.CheckNoteNone)
}

// Test flow:
//  1. On a fake clock let the first host take the call and never reply.
//  2. Run two steps and expect each call cut off, the second host asked and both rows of the step saved.
func TestAHostThatNeverRepliesDoesNotHoldTheStep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, "A", "B", "C")
		r.session.hangs, r.session.takesFor = "B", time.Hour
		r.request(operatorKeyID)
		started := time.Now()
		r.stepTimes(2)
		if took := time.Since(started); took != 2*callTimeout {
			t.Fatalf("two steps took %v, want %v", took, 2*callTimeout)
		}
		r.expectAsked("B", "B", "C")
		if check := r.expectState(store.CheckWaiting, store.CheckNoteNone); check.Host != "C" {
			t.Fatalf("asked host %q stored, want C", check.Host)
		}
	})
}

// Test flow:
//  1. Let host B take the check and the deadline pass, then request again.
//  2. Expect host C asked, and a late "valid" of B still recognised.
func TestAHostThatTookTheCheckIsRememberedAfterNoResult(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.request(operatorKeyID)
	r.stepTimes(1)
	r.now = r.now.Add(2 * time.Hour)
	r.stepTimes(1)
	r.expectState(store.CheckNoResult, store.CheckNoteNone)
	r.now = testStart
	r.request(operatorKeyID)
	r.stepTimes(1)
	r.expectAsked("B", "C")
	r.session.validatedBy("B")
	r.stepTimes(1)
	r.expectState(store.CheckValid, store.CheckNoteNone)
}

// Test flow:
//  1. Let host B take the check of a text answer and of a video, and say for ever that it is still at it.
//  2. Expect no other host asked before the wait for a verdict of that kind is over, and host C asked in the step that ends it.
//  3. Let the verdict of B appear and expect it to decide the check.
func TestAHostThatDeliversNoVerdictIsNotWaitedForAlone(t *testing.T) {
	for name, kind := range map[string]struct {
		inputTokens uint64
		wait        time.Duration
	}{
		"text":  {inputTokens: 80, wait: verdictWait},
		"video": {inputTokens: 0, wait: videoVerdictWait},
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, "A", "B", "C", "D")
			r.session.change(func(record *types.InferenceRecord) { record.InputTokens, record.OutputTokens = kind.inputTokens, 40 })
			r.session.replies["B"] = []reply{{answer: host.CheckAnswerTaken}, {answer: host.CheckAnswerAlreadyChecked}}
			r.request(testClient)
			r.stepTimes(int(kind.wait / stepInterval))
			if slices.Contains(r.session.asked, "C") {
				t.Fatalf("asked hosts %v before the wait was over, want only B", r.session.asked)
			}
			r.stepTimes(1)
			if last := r.session.asked[len(r.session.asked)-1]; last != "C" {
				t.Fatalf("the last host asked is %s, want C", last)
			}
			r.expectState(store.CheckWaiting, store.CheckNoteNone)
			r.session.validatedBy("B")
			r.stepTimes(1)
			if check := r.expectState(store.CheckValid, store.CheckNoteNone); check.Host != "B" {
				t.Fatalf("the checker is %q, want B", check.Host)
			}
		})
	}
}

// Test flow:
//  1. Let host B take the check without a verdict, and let the only other host refuse it, once per refusal.
//  2. Expect the check still waiting after the wait for B, and the late verdict of B to decide it.
//  3. Without that verdict expect "no result" at the deadline.
func TestATakenCheckStaysOpenWhenNoOtherHostTakesIt(t *testing.T) {
	for _, refusal := range []host.CheckAnswer{host.CheckAnswerQuota, host.CheckAnswerTooLate} {
		t.Run(refusal.String(), func(t *testing.T) {
			open := func() *rig {
				r := newRig(t, "A", "B", "C")
				r.session.replies["C"] = []reply{{answer: refusal}}
				r.request(testClient)
				r.stepTimes(int(verdictWait/stepInterval) + 2)
				if !slices.Contains(r.session.asked, "C") {
					t.Fatalf("asked hosts %v, want C among them", r.session.asked)
				}
				r.expectState(store.CheckWaiting, store.CheckNoteNone)
				return r
			}
			decided := open()
			decided.session.validatedBy("B")
			decided.stepTimes(1)
			decided.expectState(store.CheckValid, store.CheckNoteNone)

			undecided := open()
			undecided.now = undecided.now.Add(2 * time.Hour)
			undecided.stepTimes(1)
			undecided.expectState(store.CheckNoResult, store.CheckNoteNone)
		})
	}
}

// Test flow:
//  1. Date the confirmation of an answer further before its start than the whole window, and start it now.
//  2. Expect a host asked in the first step.
func TestAnAnswerConfirmedBeforeItsStartIsChecked(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.session.change(func(record *types.InferenceRecord) {
		record.StartedAt, record.ConfirmedAt = testStart.Unix(), testStart.Add(-2*time.Hour).Unix()
	})
	r.request(testClient)
	r.stepTimes(1)
	r.expectAsked("B")
	r.expectState(store.CheckWaiting, store.CheckNoteNone)
}

// Test flow:
//  1. Send an answer to a check for the first time when no host can take it any more: past the deadline, sealed, and while the escrow finalizes.
//  2. Expect "too late" at once, the same row stored, nothing counted for the client and no host asked.
//  3. Do the same with a sealed answer that a vote rejected and expect that verdict instead.
func TestALateRequestCountsNothing(t *testing.T) {
	tests := []struct {
		name   string
		change func(r *rig)
		state  store.CheckState
		reason store.CheckNote
	}{
		{"past the deadline", func(r *rig) { r.now = r.now.Add(2 * time.Hour) }, store.CheckNotChecked, store.CheckNoteTooLate},
		{"sealed", func(r *rig) { r.session.seal() }, store.CheckNotChecked, store.CheckNoteTooLate},
		{"finalizing", func(r *rig) { r.session.phase = types.PhaseFinalizing }, store.CheckNotChecked, store.CheckNoteTooLate},
		{"sealed as invalidated", func(r *rig) {
			r.session.change(func(record *types.InferenceRecord) { record.Status = types.StatusInvalidated })
			r.session.seal()
		}, store.CheckInvalidated, store.CheckNoteNone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := newRig(t, "A", "B", "C")
			tt.change(r)
			returned := r.request(testClient)
			r.stepTimes(1)
			stored := r.expectState(tt.state, tt.reason)
			if returned.State != tt.state || returned.Reason != tt.reason {
				t.Fatalf("Request() = %q with reason %q, want %q with %q", returned.State, returned.Reason, tt.state, tt.reason)
			}
			if stored.ClientRequests != 0 || stored.Requests != 0 {
				t.Fatalf("the late request counts %d for the client and %d in all, want 0 and 0", stored.ClientRequests, stored.Requests)
			}
			r.expectAsked()
		})
	}
}

// Test flow:
//  1. Let host B take the check and the deadline pass without a verdict.
//  2. Request again as the client, run a step, and expect the same row, no second check counted and no further call.
func TestALateRepeatIsNotCounted(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.request(testClient)
	r.stepTimes(1)
	r.now = r.now.Add(2 * time.Hour)
	r.stepTimes(1)
	r.expectState(store.CheckNoResult, store.CheckNoteNone)
	r.request(testClient)
	r.stepTimes(1)
	if check := r.expectState(store.CheckNoResult, store.CheckNoteNone); check.ClientRequests != 1 || check.Requests != 1 {
		t.Fatalf("the row counts %d requests of the client and %d in all, want 1 and 1", check.ClientRequests, check.Requests)
	}
	r.expectAsked("B")
}

// Test flow:
//  1. Let host B confirm the answer and send it to a check again.
//  2. Expect host C asked and the state back at waiting.
//  3. Let C's result open a vote and expect that the "valid" of B does not hide it.
func TestASecondCheckAfterValidAsksAnotherHost(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.request(operatorKeyID)
	r.stepTimes(1)
	r.session.validatedBy("B")
	r.stepTimes(1)
	r.expectState(store.CheckValid, store.CheckNoteNone)
	r.request(operatorKeyID)
	r.stepTimes(1)
	r.expectAsked("B", "C")
	r.expectState(store.CheckWaiting, store.CheckNoteNone)
	r.session.validatedBy("C")
	r.session.change(func(record *types.InferenceRecord) { record.Status, record.VotesInvalid = types.StatusChallenged, 1 })
	r.stepTimes(1)
	r.expectState(store.CheckVoteOpen, store.CheckNoteNone)
}

// Test flow:
//  1. Request a check of a running one and expect the same row and no second round.
//  2. Name an unknown nonce and an unknown escrow, and expect the two errors.
func TestRequestOfARunningOrUnknownAnswer(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.request(operatorKeyID)
	if again := r.request(operatorKeyID); again.Requests != 1 {
		t.Fatalf("the running check counts %d requests, want 1", again.Requests)
	}
	if _, err := r.Request(t.Context(), Order{EscrowID: testEscrow, Nonce: 41}); !errors.Is(err, ErrUnknownAnswer) {
		t.Fatalf("Request(unknown nonce) = %v, want %v", err, ErrUnknownAnswer)
	}
	if _, err := r.Request(t.Context(), Order{EscrowID: "8", Nonce: testNonce}); !errors.Is(err, ErrUnknownEscrow) {
		t.Fatalf("Request(unknown escrow) = %v, want %v", err, ErrUnknownEscrow)
	}
}

// Test flow:
//  1. Let a client check one answer of an executor twice and see two hosts confirm it.
//  2. Expect its third check of that executor refused, and an operator's still accepted.
//  3. Record three more answers served to the client by that executor, then a fourth, and expect the budget to open at the fourth.
func TestAClientHasABudgetPerExecutor(t *testing.T) {
	r := newRig(t, "A", "B", "C", "D")
	for _, checker := range []string{"B", "C"} {
		r.request(testClient)
		r.stepTimes(1)
		r.session.validatedBy(checker)
		r.stepTimes(1)
		r.expectState(store.CheckValid, store.CheckNoteNone)
	}
	order := Order{EscrowID: testEscrow, Nonce: testNonce, ClientKeyID: testClient}
	if _, err := r.Request(t.Context(), order); !errors.Is(err, ErrClientBudgetSpent) {
		t.Fatalf("Request(over the budget) = %v, want %v", err, ErrClientBudgetSpent)
	}
	r.request(operatorKeyID)
	r.stepTimes(1)
	r.session.validatedBy("D")
	r.stepTimes(1)
	for served := range answersPerCheck {
		if _, err := r.Request(t.Context(), order); !errors.Is(err, ErrClientBudgetSpent) {
			t.Fatalf("Request(after %d answers) = %v, want %v", served, err, ErrClientBudgetSpent)
		}
		r.recordServed(served)
	}
	r.request(testClient)
}

// Test flow:
//  1. Tell the service that an escrow leaves routing while it is still active, and expect no decision.
//  2. Tell it again after finalize settled the record as invalidated.
//  3. Expect the final verdict without a step.
func TestAClosingEscrowGetsALastLook(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.request(operatorKeyID)
	r.stepTimes(1)
	r.EscrowClosing(testEscrow, r.session)
	r.expectState(store.CheckWaiting, store.CheckNoteNone)
	r.session.validatedBy("B")
	r.session.change(func(record *types.InferenceRecord) { record.Status, record.VotesInvalid = types.StatusInvalidated, 2 })
	r.session.phase = types.PhaseSettlement
	r.EscrowClosing(testEscrow, r.session)
	if check := r.expectState(store.CheckInvalidated, store.CheckNoteNone); !check.Final || check.VotesInvalid != 2 {
		t.Fatalf("final %v with %d votes against, want a final check with 2", check.Final, check.VotesInvalid)
	}
}

// Test flow:
//  1. Finish a check and pass the retention.
//  2. Expect the row gone.
func TestOldChecksAreDeleted(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.session.change(func(record *types.InferenceRecord) { record.Status = types.StatusTimedOut })
	r.request(operatorKeyID)
	r.stepTimes(1)
	r.now = r.now.Add(25 * time.Hour)
	r.stepTimes(1)
	if _, found, err := r.Find(t.Context(), testEscrow, testNonce); found || err != nil {
		t.Fatalf("Find() = found %v, error %v, want no row", found, err)
	}
}

// Test flow:
//  1. Request a check while the executor does not answer, and expect no host asked and the reason shown.
//  2. Bring the executor back and expect the first host asked.
//  3. In a second escrow leave it away, and expect no host asked in the last step before the wait is over and the first one asked in the next.
//  4. In a third one let the deadline pass within the wait and expect the same reason in the final state.
func TestAnUnreachableExecutorHoldsTheCheckBackForAWhile(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.session.unreachable[testExecutor] = true
	r.request(operatorKeyID)
	r.stepTimes(2)
	r.expectAsked()
	r.expectState(store.CheckWaiting, store.CheckNoteExecutorUnreachable)
	r.session.unreachable[testExecutor] = false
	r.stepTimes(1)
	r.expectAsked("B")
	r.expectState(store.CheckWaiting, store.CheckNoteNone)

	away := newRig(t, "A", "B", "C")
	away.session.unreachable[testExecutor] = true
	away.request(operatorKeyID)
	away.stepTimes(int(executorWait/stepInterval) - 1)
	away.expectAsked()
	away.stepTimes(1)
	away.expectAsked("B")
	away.expectState(store.CheckWaiting, store.CheckNoteNone)

	late := newRig(t, "A", "B", "C")
	late.session.unreachable[testExecutor] = true
	late.now = testStart.Add(80*time.Minute - 2*stepInterval)
	late.request(operatorKeyID)
	late.stepTimes(2)
	late.expectAsked()
	late.expectState(store.CheckNotChecked, store.CheckNoteExecutorUnreachable)
}

// Test flow:
//  1. Let host B stay silent twice though it took the check, let host C take it too, and let both confirm the answer.
//  2. Let the client ask again and run a step.
//  3. Expect host D asked, and the old results of B and C not taken for a new one.
func TestASecondCheckForgetsEveryHostThatConfirmed(t *testing.T) {
	r := newRig(t, "A", "B", "C", "D")
	r.session.replies["B"] = []reply{{err: errNoReply}}
	r.request(testClient)
	r.stepTimes(2)
	r.session.validatedBy("B")
	r.session.validatedBy("C")
	r.stepTimes(1)
	r.expectState(store.CheckValid, store.CheckNoteNone)
	r.request(testClient)
	r.stepTimes(1)
	r.expectAsked("B", "B", "C", "D")
	r.expectState(store.CheckWaiting, store.CheckNoteNone)
}

// Test flow:
//  1. On a fake clock request more checks than a step advances at once, all of answers whose first host takes 19 seconds to reply, and one behind them that another host is asked for.
//  2. Run one step and expect every check asked and saved, within the time of two rounds of calls.
func TestASlowHostDoesNotHoldBackTheOtherChecks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, "A", "B", "C", "D")
		r.session.hangs, r.session.takesFor = "B", 19*time.Second
		const slowChecks = checksAtOnce + 1
		for index := range slowChecks + 1 {
			nonce, executor := uint64(100+index), "A"
			if index == slowChecks {
				executor = "B"
			}
			r.session.records[nonce] = types.InferenceRecord{
				Status: types.StatusFinished, ConfirmedAt: testStart.Unix(), ExecutorSlot: uint32(addressIndex(r.session.group, executor)),
			}
			r.now = r.now.Add(time.Second)
			if _, err := r.Request(t.Context(), Order{EscrowID: testEscrow, Nonce: nonce}); err != nil {
				t.Fatalf("Request(%d) = %v, want nil", nonce, err)
			}
		}
		started := time.Now()
		r.stepTimes(1)
		if took, limit := time.Since(started), 2*r.session.takesFor; took > limit {
			t.Fatalf("the step took %v, want at most %v", took, limit)
		}
		for index := range slowChecks + 1 {
			check, _, err := r.Find(t.Context(), testEscrow, uint64(100+index))
			if err != nil || len(check.HostAnswers) != 1 {
				t.Fatalf("check %d has answers %v and error %v, want one answer", check.Nonce, check.HostAnswers, err)
			}
		}
	})
}

// Test flow:
//  1. Let a step learn a verdict while its own context has already ended.
//  2. Expect the verdict saved.
func TestAVerdictIsSavedAfterTheStepRanOut(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.request(operatorKeyID)
	r.stepTimes(1)
	r.session.validatedBy("B")
	check := r.expectState(store.CheckWaiting, store.CheckNoteNone)
	ended, end := context.WithCancel(t.Context())
	end()
	r.advance(ended, r.session, check, nil)
	r.expectState(store.CheckValid, store.CheckNoteNone)
}

// Test flow:
//  1. Read the stored row from inside the first call to a host.
//  2. Expect that host in it, so a gateway that stops during the call repeats it to the same host.
func TestTheHostIsStoredBeforeItIsCalled(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.request(operatorKeyID)
	var storedDuringTheCall string
	r.session.onCall = func() {
		check, _, _ := r.Find(t.Context(), testEscrow, testNonce)
		storedDuringTheCall = check.Host
	}
	r.stepTimes(1)
	if storedDuringTheCall != "B" {
		t.Fatalf("host %q stored during the call, want B", storedDuringTheCall)
	}
}

// Test flow:
//  1. Let a sampled validation of a host nobody asked open the vote.
//  2. Expect the vote shown and nothing counted against the executor, because the requested check did not find it.
func TestAVoteOpenedByAnotherHostIsNotCounted(t *testing.T) {
	r := newRig(t, "A", "B", "C")
	r.request(operatorKeyID)
	r.stepTimes(1)
	r.session.validatedBy("C")
	r.session.change(func(record *types.InferenceRecord) { record.Status = types.StatusChallenged })
	r.stepTimes(1)
	r.expectState(store.CheckVoteOpen, store.CheckNoteNone)
	if len(r.invalid) != 0 {
		t.Fatalf("invalid results counted %v, want none", r.invalid)
	}
}
