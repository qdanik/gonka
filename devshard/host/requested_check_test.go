package host

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"devshard"
	"devshard/internal/testutil"
	"devshard/signing"
	"devshard/state"
	"devshard/stub"
	"devshard/types"
)

const requestedCheckTestBalance = 1_000_000

type checkEscrow struct {
	signers []*signing.Secp256k1Signer
	user    *signing.Secp256k1Signer
	group   []types.SlotAssignment
	config  types.SessionConfig
	nonce   uint64
	diffs   []types.Diff

	startedAt   int64
	confirmedAt int64
}

func newCheckEscrow(t *testing.T, slotsPerSigner ...int) *checkEscrow {
	t.Helper()
	e := &checkEscrow{user: testutil.MustGenerateKey(t), startedAt: 1000, confirmedAt: 2000}
	for range slotsPerSigner {
		e.signers = append(e.signers, testutil.MustGenerateKey(t))
	}
	e.group = testutil.MakeMultiSlotGroup(e.signers, slotsPerSigner)
	e.config = types.SessionConfig{
		RefusalTimeout:            60,
		ExecutionTimeout:          1200,
		TokenPrice:                1,
		VoteThreshold:             uint32(len(e.group)) / 2,
		InferenceSealGraceNonces:  1000,
		InferenceSealGraceSeconds: 3600,
	}
	return e
}

func (e *checkEscrow) newHost(t *testing.T, idx int, validator devshard.ValidationEngine) *Host {
	t.Helper()
	sm, err := state.NewStateMachine("escrow-1", e.config, e.group, requestedCheckTestBalance, e.user.Address(), signing.NewSecp256k1Verifier(),
		testutil.MustMemoryStore(t, "escrow-1", e.user.Address(), e.config, e.group, requestedCheckTestBalance))
	require.NoError(t, err)
	h, err := NewHost(sm, e.signers[idx], stub.NewInferenceEngine(), "escrow-1", e.group, nil, WithValidator(validator), WithEpochID(1))
	require.NoError(t, err)
	if validator != nil {
		h.validationQueue = make(chan validateJob, 64)
	}
	e.sync(t, h)
	return h
}

func (e *checkEscrow) sync(t *testing.T, hosts ...*Host) {
	t.Helper()
	for _, h := range hosts {
		_, err := h.HandleRequest(context.Background(), HostRequest{Diffs: e.diffs[h.LatestNonce():]})
		require.NoError(t, err)
	}
}

func (e *checkEscrow) add(t *testing.T, txs ...*types.DevshardTx) {
	t.Helper()
	e.nonce++
	e.diffs = append(e.diffs, testutil.SignDiff(t, e.user, "escrow-1", e.nonce, txs))
}

func (e *checkEscrow) signerOf(slot uint32) *signing.Secp256k1Signer {
	for _, s := range e.signers {
		if s.Address() == e.group[slot].ValidatorAddress {
			return s
		}
	}
	return nil
}

func (e *checkEscrow) finish(t *testing.T) uint64 {
	t.Helper()
	id := e.nonce + 1
	start := testutil.StartTx(id)
	start.GetStartInference().StartedAt = e.startedAt
	e.add(t, start)
	slot := uint32(id % uint64(len(e.group)))
	executor := e.signerOf(slot)
	receipt := testutil.SignExecutorReceipt(t, executor, "escrow-1", id, testutil.TestPromptHash[:], "llama", 100, testutil.TestMaxTokens, e.startedAt, e.confirmedAt)
	msg := &types.MsgFinishInference{
		InferenceId: id, ResponseHash: stub.NewInferenceEngine().ResponseHash, ServedHash: testutil.TestServedHash,
		InputTokens: 80, OutputTokens: 40, ExecutorSlot: slot, EscrowId: "escrow-1",
	}
	msg.ProposerSig = testutil.SignProposerTx(t, executor, msg)
	e.add(t,
		&types.DevshardTx{Tx: &types.DevshardTx_ConfirmStart{ConfirmStart: &types.MsgConfirmStart{InferenceId: id, ExecutorSig: receipt, ConfirmedAt: e.confirmedAt}}},
		&types.DevshardTx{Tx: &types.DevshardTx_FinishInference{FinishInference: msg}})
	return id
}

func (e *checkEscrow) finishBy(t *testing.T, slot uint32) uint64 {
	t.Helper()
	for uint32((e.nonce+1)%uint64(len(e.group))) != slot {
		e.add(t)
	}
	return e.finish(t)
}

func (e *checkEscrow) validation(t *testing.T, id uint64, slot uint32, valid bool) *types.DevshardTx {
	t.Helper()
	msg := &types.MsgValidation{InferenceId: id, ValidatorSlot: slot, Valid: valid, EscrowId: "escrow-1"}
	msg.ProposerSig = testutil.SignProposerTx(t, e.signerOf(slot), msg)
	return &types.DevshardTx{Tx: &types.DevshardTx_Validation{Validation: msg}}
}

func (e *checkEscrow) vote(t *testing.T, id uint64, slot uint32, valid bool) *types.DevshardTx {
	t.Helper()
	msg := &types.MsgValidationVote{InferenceId: id, VoterSlot: slot, VoteValid: valid, EscrowId: "escrow-1"}
	msg.ProposerSig = testutil.SignProposerTx(t, e.signerOf(slot), msg)
	return &types.DevshardTx{Tx: &types.DevshardTx_ValidationVote{ValidationVote: msg}}
}

func requestCheck(h *Host, id uint64) CheckAnswer {
	return h.RequestCheck(id)
}

func runRequestedCheck(t *testing.T, h *Host, id uint64) *types.DevshardTx {
	t.Helper()
	require.Equal(t, CheckAnswerTaken, requestCheck(h, id))
	h.validateAsync(context.Background(), <-h.validationQueue)
	txs := h.MempoolTxs()
	require.Len(t, txs, 1)
	return txs[0]
}

func liveRecord(t *testing.T, h *Host, id uint64) types.InferenceRecord {
	t.Helper()
	rec, ok := h.sm.GetInference(id)
	require.True(t, ok)
	return rec
}

// Test flow:
//  1. Start from facts that every rule accepts.
//  2. Break one rule per row, with the time and nonce limits at, below and above the edge.
//  3. Expect the reason of exactly that rule.
func TestDecideRequestedCheck(t *testing.T) {
	const confirmedAt, timeout, grace = 10_000, 1_920, 3_600
	const deadline = confirmedAt + timeout + grace/2
	tests := []struct {
		name   string
		change func(f *requestedCheckFacts)
		want   CheckAnswer
	}{
		{"accepted", func(*requestedCheckFacts) {}, CheckAnswerTaken},
		{"not live", func(f *requestedCheckFacts) { f.record = nil }, CheckAnswerNotFinished},
		{"started", func(f *requestedCheckFacts) { f.record.Status = types.StatusStarted }, CheckAnswerNotFinished},
		{"vote already open", func(f *requestedCheckFacts) { f.record.Status = types.StatusChallenged }, CheckAnswerNotFinished},
		{"invalidated", func(f *requestedCheckFacts) { f.record.Status = types.StatusInvalidated }, CheckAnswerNotFinished},
		{"own answer", func(f *requestedCheckFacts) { f.ownAnswer = true }, CheckAnswerOwnAnswer},
		{"already checked", func(f *requestedCheckFacts) { f.alreadyChecked = true }, CheckAnswerAlreadyChecked},
		{"ended without a verdict", func(f *requestedCheckFacts) { f.endedUnjudged = true }, CheckAnswerCannotCheck},
		{"second before the deadline", func(f *requestedCheckFacts) { f.window.StateClock = deadline - 1 }, CheckAnswerTaken},
		{"at the deadline", func(f *requestedCheckFacts) { f.window.StateClock = deadline }, CheckAnswerTaken},
		{"second after the deadline", func(f *requestedCheckFacts) { f.window.StateClock = deadline + 1 }, CheckAnswerTooLate},
		{"confirmed before its start, at the deadline", func(f *requestedCheckFacts) {
			f.record.StartedAt, f.record.ConfirmedAt, f.window.StateClock = confirmedAt, 1, deadline
		}, CheckAnswerTaken},
		{"confirmed before its start, second after the deadline", func(f *requestedCheckFacts) {
			f.record.StartedAt, f.record.ConfirmedAt, f.window.StateClock = confirmedAt, 1, deadline+1
		}, CheckAnswerTooLate},
		{"33 nonces left", func(f *requestedCheckFacts) { f.window.MaxActiveNonce = f.window.LatestNonce + 33 }, CheckAnswerTaken},
		{"32 nonces left", func(f *requestedCheckFacts) { f.window.MaxActiveNonce = f.window.LatestNonce + 32 }, CheckAnswerTaken},
		{"31 nonces left", func(f *requestedCheckFacts) { f.window.MaxActiveNonce = f.window.LatestNonce + 31 }, CheckAnswerTooLate},
		{"finalizing", func(f *requestedCheckFacts) { f.window.Phase = types.PhaseFinalizing }, CheckAnswerTooLate},
		{"no credit", func(f *requestedCheckFacts) { f.hasCredit = false }, CheckAnswerNoCredit},
		{"last of the quota", func(f *requestedCheckFacts) { f.taken = f.allowance - 1 }, CheckAnswerTaken},
		{"quota spent", func(f *requestedCheckFacts) { f.taken = f.allowance }, CheckAnswerQuota},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			facts := requestedCheckFacts{
				record: &types.InferenceRecord{Status: types.StatusFinished, ConfirmedAt: confirmedAt},
				window: requestedCheckWindow{
					Config:         types.SessionConfig{ExecutionTimeout: timeout, InferenceSealGraceSeconds: grace},
					StateClock:     confirmedAt,
					LatestNonce:    100,
					MaxActiveNonce: 1_000,
				},
				hasCredit: true,
				allowance: 2,
			}
			tt.change(&facts)
			require.Equal(t, tt.want, decideRequestedCheck(facts))
		})
	}
}

// Test flow:
//  1. Draw 500 random slot layouts, an executor and a number of finished answers.
//  2. Add up the allowances of all addresses and expect exactly 3 + finished/4, or 0 when the executor owns every slot.
//  3. Expect no allowance for the executor, and none that shrinks as answers finish.
//  4. For the first answer expect min(3, other addresses) different addresses to be allowed.
func TestRequestedCheckAllowance_BoundAndSmallEscrow(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for range 500 {
		addresses := 1 + rng.Intn(16)
		group := make([]types.SlotAssignment, addresses+rng.Intn(112))
		present := map[string]bool{}
		for i := range group {
			addr := fmt.Sprintf("host-%d", rng.Intn(addresses))
			group[i] = types.SlotAssignment{SlotID: uint32(i), ValidatorAddress: addr}
			present[addr] = true
		}
		executor := group[rng.Intn(len(group))].ValidatorAddress
		finished := uint64(rng.Intn(5_000))
		others := len(present) - 1

		var total, first uint64
		for addr := range present {
			allowance := requestedCheckAllowance(group, executor, addr, finished)
			total += allowance
			require.LessOrEqual(t, allowance, requestedCheckAllowance(group, executor, addr, finished+1))
			if requestedCheckAllowance(group, executor, addr, 1) > 0 {
				first++
			}
		}
		require.Zero(t, requestedCheckAllowance(group, executor, executor, finished))
		if others == 0 {
			require.Zero(t, total)
			continue
		}
		require.Equal(t, 3+finished/4, total, "group %v executor %s", group, executor)
		require.EqualValues(t, min(3, others), first)
	}
}

// Test flow:
//  1. Take the two documented layouts of 16 slots: one slot per address, and slots split 8, 4, 2, 2.
//  2. Expect the documented allowances per address at each number of finished answers.
func TestRequestedCheckAllowance_DocumentedNumbers(t *testing.T) {
	single := make([]types.SlotAssignment, 16)
	for i := range single {
		single[i] = types.SlotAssignment{SlotID: uint32(i), ValidatorAddress: fmt.Sprintf("host-%d", i)}
	}
	for finished, want := range map[uint64]uint64{1: 3, 12: 6, 100: 28, 1000: 253} {
		var total uint64
		for _, slot := range single {
			total += requestedCheckAllowance(single, "host-0", slot.ValidatorAddress, finished)
		}
		require.Equal(t, want, total, "finished %d", finished)
	}

	var split []types.SlotAssignment
	for i, addr := range []string{"A", "A", "A", "A", "A", "A", "A", "A", "B", "B", "B", "B", "C", "C", "D", "D"} {
		split = append(split, types.SlotAssignment{SlotID: uint32(i), ValidatorAddress: addr})
	}
	for finished, want := range map[uint64][3]uint64{1: {1, 1, 1}, 12: {2, 2, 2}, 100: {14, 7, 7}, 1000: {126, 64, 63}} {
		got := [3]uint64{}
		for i, addr := range []string{"B", "C", "D"} {
			got[i] = requestedCheckAllowance(split, "A", addr, finished)
		}
		require.Equal(t, want, got, "finished %d", finished)
	}
}

// Test flow:
//  1. Finish one answer of slot 1 in an escrow of four hosts.
//  2. Request a check from the host before, while and after it validates the answer, and expect one job and then "already checked".
//  3. Include the result and expect "already checked" from the signed state as well.
func TestHostRequestCheck_OncePerHost(t *testing.T) {
	e := newCheckEscrow(t, 1, 1, 1, 1)
	id := e.finishBy(t, 1)
	h := e.newHost(t, 0, &trackingValidationEngine{valid: true})

	require.Equal(t, CheckAnswerTaken, requestCheck(h, id))
	require.Equal(t, CheckAnswerAlreadyChecked, requestCheck(h, id))
	require.Len(t, h.validationQueue, 1)
	h.validateAsync(context.Background(), <-h.validationQueue)
	require.Equal(t, CheckAnswerAlreadyChecked, requestCheck(h, id))

	e.add(t, h.MempoolTxs()...)
	e.sync(t, h)
	require.Empty(t, h.MempoolTxs())
	require.Equal(t, CheckAnswerAlreadyChecked, requestCheck(h, id))
	require.Equal(t, CheckAnswerNotFinished, requestCheck(h, id+1000))
	require.Empty(t, h.validationQueue)
}

// Test flow:
//  1. Give one address slots 0 and 2 of a group and finish an answer on slot 2.
//  2. Expect that address to refuse it as its own even though its first slot did not execute it.
func TestHostRequestCheck_OwnAnswerByAddress(t *testing.T) {
	e := newCheckEscrow(t, 1, 1)
	e.group = append(e.group, types.SlotAssignment{SlotID: 2, ValidatorAddress: e.signers[0].Address()})
	id := e.finishBy(t, 2)
	require.Equal(t, CheckAnswerOwnAnswer, requestCheck(e.newHost(t, 0, &trackingValidationEngine{}), id))
	require.Equal(t, CheckAnswerTaken, requestCheck(e.newHost(t, 1, &trackingValidationEngine{}), id))
}

// Test flow:
//  1. Finish an answer, then a second one whose confirmation puts the state clock exactly on the first one's deadline, and expect the first to be taken.
//  2. Do the same one second later and expect "too late".
//  3. Give the host a chain nonce limit that leaves 32 active nonces and expect "taken", then one that leaves 31 and expect "too late".
//  4. Start finalization and expect "too late".
func TestHostRequestCheck_WindowFromState(t *testing.T) {
	answer := func(clock int64, maxNonce uint64, finalize bool) CheckAnswer {
		e := newCheckEscrow(t, 1, 1, 1, 1)
		id := e.finishBy(t, 1)
		e.confirmedAt = clock
		e.finish(t)
		if finalize {
			e.add(t, &types.DevshardTx{Tx: &types.DevshardTx_FinalizeRound{FinalizeRound: &types.MsgFinalizeRound{}}})
		}
		h := e.newHost(t, 2, &trackingValidationEngine{})
		if maxNonce > 0 {
			h.maxNonce = devshard.StaticMaxNonce(h.LatestNonce() + maxNonce + types.FinalizeNonceReserve(len(e.group)))
		}
		return requestCheck(h, id)
	}
	const deadline = 2000 + 1200 + 3600/2
	require.Equal(t, CheckAnswerTaken, answer(deadline, 0, false))
	require.Equal(t, CheckAnswerTooLate, answer(deadline+1, 0, false))
	require.Equal(t, CheckAnswerTaken, answer(2000, 32, false))
	require.Equal(t, CheckAnswerTooLate, answer(2000, 31, false))
	require.Equal(t, CheckAnswerTooLate, answer(2000, 0, true))
}

// Test flow:
//  1. Finish an answer whose confirmation is dated further before its start than the whole window, then an honest one that sets the state clock.
//  2. Ask a host that applied both diffs and expect the first answer to be taken.
func TestHostRequestCheck_ConfirmedBeforeItsStart(t *testing.T) {
	e := newCheckEscrow(t, 1, 1, 1, 1)
	e.startedAt = 100_000
	e.confirmedAt = e.startedAt - e.config.ExecutionTimeout - int64(e.config.InferenceSealGraceSeconds)
	id := e.finishBy(t, 1)
	e.confirmedAt = e.startedAt
	e.finishBy(t, 3)
	h := e.newHost(t, 2, &trackingValidationEngine{})
	require.Equal(t, CheckAnswerTaken, requestCheck(h, id))
}

type unjudgingEngine struct{ err error }

func (e *unjudgingEngine) Validate(context.Context, devshard.ValidateRequest) (*devshard.ValidateResult, error) {
	return nil, e.err
}

// Test flow:
//  1. Ask a host whose engine ends without a verdict, once per way to end: a skip, a missing credit, a failed node, and a stop before the job runs.
//  2. Expect "taken", then "already checked" while the job waits, then "cannot check" on every later call.
//  3. Expect one unit of the quota spent, however often the call was repeated.
func TestHostRequestCheck_EndedWithoutVerdict(t *testing.T) {
	tests := []struct {
		name    string
		err     error
		stopped bool
	}{
		{name: "text answer the engine skips", err: devshard.ErrValidationSkipped},
		{name: "video answer the engine cannot compare", err: fmt.Errorf("%w: a failed check of a video is only logged", devshard.ErrValidationNotComparable)},
		{name: "credit spent meanwhile", err: devshard.ErrValidationDeferred},
		{name: "node failed", err: errors.New("node failed")},
		{name: "host stops before the job runs", stopped: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newCheckEscrow(t, 1, 1, 1, 1)
			id := e.finishBy(t, 1)
			h := e.newHost(t, 0, &unjudgingEngine{err: tt.err})

			require.Equal(t, CheckAnswerTaken, requestCheck(h, id))
			require.Equal(t, CheckAnswerAlreadyChecked, requestCheck(h, id))
			if tt.stopped {
				StopValidationEnqueue()
				t.Cleanup(resetValidationEnqueueForTest)
			}
			h.validateAsync(context.Background(), <-h.validationQueue)
			require.Equal(t, CheckAnswerCannotCheck, requestCheck(h, id))
			require.Equal(t, CheckAnswerCannotCheck, requestCheck(h, id))
			require.EqualValues(t, 1, h.requestedChecks[e.signers[1].Address()].taken)
			require.Empty(t, h.MempoolTxs())
		})
	}
}

type freeableEngine struct {
	unjudgingEngine
	isFree bool
}

func (e *freeableEngine) CanValidate(string) bool { return e.isFree }

// Test flow:
//  1. On a fake clock draw a check that the host cannot start yet, free the host, and request a check of the same answer.
//  2. Expect one job however often the drawn check is due, then let the requested one end because the answer cannot be compared.
//  3. Expect the drawn check to start after the ordinary cooldown, and a request to be refused while it is under way.
//  4. Let the drawn check end the same way and expect the host to leave the answer alone.
func TestHostRequestCheck_LeavesTheDrawnCheckItsOwnTry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newCheckEscrow(t, 1, 1)
		e.config.ValidationRate = 10_000
		id := e.finishBy(t, 1)
		engine := &freeableEngine{unjudgingEngine: unjudgingEngine{err: devshard.ErrValidationNotComparable}}
		h := e.newHost(t, 0, engine)
		h.EnqueueDueValidations()
		require.Empty(t, h.validationQueue)

		engine.isFree = true
		require.Equal(t, CheckAnswerTaken, requestCheck(h, id))
		h.EnqueueDueValidations()
		require.Len(t, h.validationQueue, 1)
		h.validateAsync(t.Context(), <-h.validationQueue)
		h.EnqueueDueValidations()
		require.Empty(t, h.validationQueue)

		time.Sleep(validationCooldown)
		h.EnqueueDueValidations()
		require.Len(t, h.validationQueue, 1)
		require.Equal(t, CheckAnswerAlreadyChecked, requestCheck(h, id))
		drawn := <-h.validationQueue
		require.Equal(t, validationFlowShouldValidate, drawn.flow)
		h.validateAsync(t.Context(), drawn)

		time.Sleep(validationCooldown)
		h.EnqueueDueValidations()
		require.Empty(t, h.validationQueue)
	})
}

// Test flow:
//  1. On a fake clock let a drawn check end because the answer cannot be compared.
//  2. Request a check of the same answer and expect "cannot check", with no job queued and no quota spent.
//  3. Expect the host to leave the answer alone after the ordinary cooldown too.
func TestHostRequestCheck_KeepsTheHoldOfADrawnCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newCheckEscrow(t, 1, 1)
		e.config.ValidationRate = 10_000
		id := e.finishBy(t, 1)
		h := e.newHost(t, 0, &unjudgingEngine{err: devshard.ErrValidationNotComparable})
		h.EnqueueDueValidations()
		require.Len(t, h.validationQueue, 1)
		h.validateAsync(t.Context(), <-h.validationQueue)

		require.Equal(t, CheckAnswerCannotCheck, requestCheck(h, id))
		require.Empty(t, h.validationQueue)
		require.Zero(t, h.requestedChecks[e.signers[1].Address()].taken)

		time.Sleep(validationCooldown)
		h.EnqueueDueValidations()
		require.Empty(t, h.validationQueue)
	})
}

// Test flow:
//  1. Remember one more ended check than the memory holds.
//  2. Expect the oldest to be forgotten and the rest kept.
func TestRememberEndedCheck_DropsTheOldest(t *testing.T) {
	h := &Host{}
	for id := uint64(1); id <= requestedCheckEndedMemory+1; id++ {
		h.rememberEndedCheckLocked(id)
	}
	require.Len(t, h.requestedChecksEnded, requestedCheckEndedMemory)
	require.EqualValues(t, 2, h.requestedChecksEnded[0])
	require.EqualValues(t, requestedCheckEndedMemory+1, h.requestedChecksEnded[requestedCheckEndedMemory-1])
}

// Test flow:
//  1. Build hosts that cannot check: no validator, no credit, a full queue, a closed host.
//  2. Expect each to answer with its own reason.
//  3. Open the queue again and expect a refusal not to have spent the quota.
func TestHostRequestCheck_CannotCheck(t *testing.T) {
	e := newCheckEscrow(t, 1, 1, 1, 1)
	id := e.finishBy(t, 1)

	require.Equal(t, CheckAnswerUnavailable, requestCheck(e.newHost(t, 0, nil), id))
	require.Equal(t, CheckAnswerNoCredit, requestCheck(e.newHost(t, 0, &creditGatedValidator{}), id))

	h := e.newHost(t, 0, &trackingValidationEngine{})
	open := h.validationQueue
	h.validationQueue = make(chan validateJob)
	require.Equal(t, CheckAnswerUnavailable, requestCheck(h, id))
	h.validationQueue = open
	require.Zero(t, h.requestedChecks[e.signers[1].Address()].taken)
	require.Equal(t, CheckAnswerTaken, requestCheck(h, id))

	closed := e.newHost(t, 0, &trackingValidationEngine{})
	closed.Close()
	require.Equal(t, CheckAnswerUnavailable, requestCheck(closed, id))
}

// Test flow:
//  1. Finish answers of slot 1 in an escrow of four single-slot hosts and ask one host to check every one.
//  2. Expect it to take exactly its allowance and answer "quota" to the rest.
//  3. Build the host again over the same history, as a restart does, and expect only a share of the starting checks back.
func TestHostRequestCheck_QuotaAndRestart(t *testing.T) {
	e := newCheckEscrow(t, 1, 1, 1, 1)
	h := e.newHost(t, 2, &trackingValidationEngine{valid: true})
	var ids []uint64
	for range 20 {
		ids = append(ids, e.finishBy(t, 1))
	}
	e.sync(t, h)

	executor, checker := e.signers[1].Address(), e.signers[2].Address()
	taken := func(h *Host) (n uint64) {
		for _, id := range ids {
			switch answer := requestCheck(h, id); answer {
			case CheckAnswerTaken:
				n++
				h.validateAsync(context.Background(), <-h.validationQueue)
			default:
				require.Contains(t, []CheckAnswer{CheckAnswerQuota, CheckAnswerAlreadyChecked}, answer)
			}
		}
		return n
	}
	require.EqualValues(t, 3, requestedCheckAllowance(e.group, executor, checker, 20))
	require.EqualValues(t, 3, taken(h))

	restarted, err := NewHost(h.sm, e.signers[2], stub.NewInferenceEngine(), "escrow-1", e.group, nil, WithValidator(&trackingValidationEngine{valid: true}), WithEpochID(1))
	require.NoError(t, err)
	restarted.validationQueue = make(chan validateJob, 64)
	require.EqualValues(t, 1, taken(restarted))
}

// Test flow:
//  1. Apply the first half of the diffs through a request and write the second half to the store only.
//  2. Catch up from the store.
//  3. Expect every finished answer to be counted once for its executor, and a second catch-up to add nothing.
func TestHostRequestCheck_CountsBothApplyPaths(t *testing.T) {
	e := newCheckEscrow(t, 1, 1, 1, 1)
	for range 8 {
		e.finish(t)
	}
	store := testutil.MustMemoryStore(t, "escrow-1", e.user.Address(), e.config, e.group, requestedCheckTestBalance)
	writer := e.newHost(t, 0, &trackingValidationEngine{})
	half := len(e.diffs) / 2
	sm, err := state.NewStateMachine("escrow-1", e.config, e.group, requestedCheckTestBalance, e.user.Address(), signing.NewSecp256k1Verifier(), store)
	require.NoError(t, err)
	h, err := NewHost(sm, e.signers[0], stub.NewInferenceEngine(), "escrow-1", e.group, nil, WithStorage(store), WithEpochID(1))
	require.NoError(t, err)
	_, err = h.HandleRequest(context.Background(), HostRequest{Diffs: e.diffs[:half]})
	require.NoError(t, err)
	for _, diff := range e.diffs[half:] {
		require.NoError(t, store.AppendDiff("escrow-1", types.DiffRecord{Diff: diff}))
	}
	require.NoError(t, h.CatchUpFromStore(context.Background()))
	require.NoError(t, h.CatchUpFromStore(context.Background()))

	require.Equal(t, writer.LatestNonce(), h.LatestNonce())
	var total uint64
	for addr, count := range h.requestedChecks {
		require.Equal(t, writer.requestedChecks[addr].finished, count.finished, addr)
		total += count.finished
	}
	require.EqualValues(t, 8, total)
}

// Test flow:
//  1. Apply the same diffs to two hosts and send requests, refused and taken, to only one of them.
//  2. Expect both state roots to stay equal.
//  3. Include the "valid" result and expect the answer still Finished, the balance unchanged and the valid weight recorded.
func TestHostRequestCheck_ValidResultChangesNoOutcome(t *testing.T) {
	e := newCheckEscrow(t, 1, 1, 1, 1)
	id := e.finishBy(t, 1)
	asked := e.newHost(t, 0, &trackingValidationEngine{valid: true})
	other := e.newHost(t, 2, &trackingValidationEngine{valid: true})

	require.Equal(t, CheckAnswerNotFinished, requestCheck(asked, id+1000))
	tx := runRequestedCheck(t, asked, id)
	askedRoot, err := asked.StateRoot()
	require.NoError(t, err)
	otherRoot, err := other.StateRoot()
	require.NoError(t, err)
	require.Equal(t, otherRoot, askedRoot)

	balance := asked.SnapshotState().Balance
	e.add(t, tx)
	e.sync(t, asked)
	require.Equal(t, balance, asked.SnapshotState().Balance)
	rec := liveRecord(t, asked, id)
	require.Equal(t, types.StatusFinished, rec.Status)
	require.EqualValues(t, 1, rec.VotesValid)
}

// Test flow:
//  1. Finish an answer in a group of 16 single slots and let a host find it invalid on request.
//  2. Include the result and expect the vote to be open with nothing refunded.
//  3. Add seven more "invalid" votes and expect 8 of 16 not to settle it.
//  4. Add the ninth and expect the answer invalidated and refunded.
func TestHostRequestCheck_InvalidResultOpensTheVote(t *testing.T) {
	slots := make([]int, 16)
	for i := range slots {
		slots[i] = 1
	}
	e := newCheckEscrow(t, slots...)
	id := e.finishBy(t, 1)
	h := e.newHost(t, 2, &trackingValidationEngine{valid: false})
	balance := h.SnapshotState().Balance
	cost := liveRecord(t, h, id).ActualCost

	e.add(t, runRequestedCheck(t, h, id))
	for slot := uint32(3); slot <= 9; slot++ {
		e.add(t, e.vote(t, id, slot, false))
	}
	e.sync(t, h)
	rec := liveRecord(t, h, id)
	require.EqualValues(t, 8, rec.VotesInvalid)
	require.Equal(t, types.StatusChallenged, rec.Status)
	require.Equal(t, balance, h.SnapshotState().Balance)

	e.add(t, e.vote(t, id, 10, false))
	e.sync(t, h)
	require.Equal(t, types.StatusInvalidated, liveRecord(t, h, id).Status)
	require.Equal(t, balance+cost, h.SnapshotState().Balance)
}

// Test flow:
//  1. Let one host check an answer and call it valid, and include that result.
//  2. Ask a second host, expect it to take the check, and let it find the answer invalid.
//  3. Expect the vote to be open with one valid and one invalid weight.
func TestHostRequestCheck_SecondHostAfterValid(t *testing.T) {
	e := newCheckEscrow(t, 1, 1, 1, 1)
	id := e.finishBy(t, 1)
	first := e.newHost(t, 0, &trackingValidationEngine{valid: true})
	second := e.newHost(t, 2, &trackingValidationEngine{valid: false})

	e.add(t, runRequestedCheck(t, first, id))
	e.sync(t, second)
	e.add(t, runRequestedCheck(t, second, id))
	e.sync(t, second)
	rec := liveRecord(t, second, id)
	require.Equal(t, types.StatusChallenged, rec.Status)
	require.EqualValues(t, 1, rec.VotesValid)
	require.EqualValues(t, 1, rec.VotesInvalid)
}

// Test flow:
//  1. Record "valid" from three slots, which is above the threshold of two, and then an "invalid" requested check.
//  2. Expect the vote to stay open although the valid side already has its majority.
//  3. Expect the next vote, whichever way it goes, to close it as Validated.
func TestHostRequestCheck_InvalidAfterValidMajority(t *testing.T) {
	for _, lastVote := range []bool{true, false} {
		e := newCheckEscrow(t, 1, 1, 1, 1, 1, 1)
		e.config.VoteThreshold = 2
		id := e.finishBy(t, 1)
		e.add(t, e.validation(t, id, 3, true), e.validation(t, id, 4, true), e.validation(t, id, 5, true))
		h := e.newHost(t, 2, &trackingValidationEngine{valid: false})

		e.add(t, runRequestedCheck(t, h, id))
		e.sync(t, h)
		rec := liveRecord(t, h, id)
		require.Equal(t, types.StatusChallenged, rec.Status)
		require.EqualValues(t, 3, rec.VotesValid)

		e.add(t, e.vote(t, id, 0, lastVote))
		e.sync(t, h)
		require.Equal(t, types.StatusValidated, liveRecord(t, h, id).Status)
	}
}
