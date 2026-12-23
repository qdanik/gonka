package engine

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"devshard/cmd/gateway/modalities"
)

type sheddingPoster struct {
	deadlinePoster
	bare *deadlinePoster

	startedMu sync.Mutex
	started   []uint64
}

func (p *sheddingPoster) start(nonce uint64) {
	p.startedMu.Lock()
	defer p.startedMu.Unlock()
	p.started = append(p.started, nonce)
}

func (p *sheddingPoster) WithoutPrompt(nonces []uint64) (TimeoutPoster, bool) {
	p.startedMu.Lock()
	defer p.startedMu.Unlock()
	for _, nonce := range nonces {
		if !slices.Contains(p.started, nonce) {
			return nil, false
		}
	}
	return p.bare, true
}

func countedPromptHold(held *atomic.Int64) func() func() {
	return func() func() {
		held.Add(1)
		return func() { held.Add(-1) }
	}
}

func shedderOwing(dueIn map[uint64]time.Duration, started ...uint64) *sheddingPoster {
	return &sheddingPoster{deadlinePoster: deadlinePoster{dueIn: dueIn}, started: started, bare: &deadlinePoster{dueIn: dueIn}}
}

func settleHoldingPrompt(t *testing.T, poster *sheddingPoster, outcome RaceOutcome) (harness *queueHarness, registration *raceRegistration, held *atomic.Int64) {
	t.Helper()
	races, harness := retryEngine(t, poster)
	poster.settledAt, poster.bare.settledAt = harness.now(), harness.now()
	held = &atomic.Int64{}
	registration = races.admit()
	registration.holdPrompt = countedPromptHold(held)
	races.settle(outcome, nil, registration)
	return harness, registration, held
}

func awaitHolds(t *testing.T, held *atomic.Int64, want int64, message string) {
	t.Helper()
	require.Eventually(t, func() bool { return held.Load() == want }, 2*time.Second, time.Millisecond, message)
}

func raceOwingAnExecutionVote() RaceOutcome {
	executed := unsettledAttempt()
	executed.Nonce = executedNonce
	return race(executed)
}

// Test flow:
//  1. Settle a race that owes a refusal vote and an execution vote whose nonce the escrow already started, counting the holds taken on the prompt.
//  2. Assert one hold is taken: the execution vote waits half an hour and reads no prompt.
//  3. Let the refusal fall due and assert its vote goes through the poster that has the prompt, and the hold is given back while the execution vote is still owed.
//  4. Fire the execution's timer and assert its vote goes through the poster without the prompt.
func TestOnlyARefusalVoteHoldsThePrompt(t *testing.T) {
	poster := shedderOwing(map[uint64]time.Duration{refusedNonce: refusalVoteDue, executedNonce: executionVoteDue}, executedNonce)
	harness, registration, held := settleHoldingPrompt(t, poster, raceOwingTwoDeadlines())
	awaitScheduled(t, harness, 2)
	require.Equal(t, int64(1), held.Load(), "holds while both votes are owed")

	harness.advance(refusalVoteDue)
	harness.fire(slices.Index(harness.scheduledDelays(), PromptRecheckDelay))
	awaitPosts(t, &poster.failingPoster, 1)
	awaitHolds(t, held, 0, "the posted refusal gives the prompt back")
	require.False(t, registration.released.Load(), "the execution vote is still owed")

	harness.advance(executionVoteDue)
	harness.fire(slices.Index(harness.scheduledDelays(), executionVoteDue))
	awaitPosts(t, &poster.bare.failingPoster, 1)
	awaitReleased(t, registration)
}

// Test flow:
//  1. Settle a race whose execution vote is due in half an hour while the escrow has not started its nonce yet, so the vote may still turn into a refusal.
//  2. Fire the recheck and assert nothing is posted, the prompt is still held and another recheck is armed.
//  3. Start the nonce, fire the next recheck, and assert the hold goes back and the vote now waits for its own deadline.
//  4. Fire that and assert the vote goes through the poster without the prompt.
func TestAWaitingVoteLetsThePromptGoOnceItsNonceIsStarted(t *testing.T) {
	poster := shedderOwing(map[uint64]time.Duration{executedNonce: executionVoteDue})
	harness, registration, held := settleHoldingPrompt(t, poster, raceOwingAnExecutionVote())
	require.Equal(t, []time.Duration{PromptRecheckDelay}, harness.scheduledDelays())

	harness.advance(PromptRecheckDelay)
	harness.fire(0)
	awaitScheduled(t, harness, 2)
	awaitHolds(t, held, 1, "a nonce that never started may still be voted refused")

	poster.start(executedNonce)
	harness.advance(PromptRecheckDelay)
	harness.fire(1)
	awaitScheduled(t, harness, 3)
	awaitHolds(t, held, 0, "an execution vote reads no prompt")
	require.Equal(t, executionVoteDue-2*PromptRecheckDelay, harness.scheduledDelays()[2])
	require.Zero(t, poster.postCount())

	harness.advance(executionVoteDue)
	harness.fire(2)
	awaitPosts(t, &poster.bare.failingPoster, 1)
	awaitReleased(t, registration)
	require.Zero(t, poster.postCount(), "votes posted with the prompt")
}

// Test flow:
//  1. Settle a race whose execution vote falls due while the escrow never started its nonce.
//  2. Assert the vote is posted by the poster that has the prompt, which a refusal needs, and the hold goes back after it.
func TestAVoteOnANonceThatNeverStartedKeepsThePrompt(t *testing.T) {
	poster := shedderOwing(map[uint64]time.Duration{executedNonce: executionVoteDue})
	harness, registration, held := settleHoldingPrompt(t, poster, raceOwingAnExecutionVote())

	harness.advance(executionVoteDue)
	harness.fire(0)
	awaitPosts(t, &poster.failingPoster, 1)
	awaitReleased(t, registration)
	awaitHolds(t, held, 0, "the posted vote gives the prompt back")
	require.Zero(t, poster.bare.postCount())
}

// Test flow:
//  1. Settle a refused attempt of a race whose request carried an image.
//  2. Assert the book never owes it, since the book keeps the prompt on disk, and the vote is still posted from memory.
func TestARefusalOverAnImageIsNotKeptInTheBook(t *testing.T) {
	poster := &failingPoster{}
	races, harness, book := bookedEngine(t, poster, nil)
	outcome := race(unsettledAttempt())
	outcome.Media = modalities.Usage{Images: 1}

	races.settle(outcome, nil, races.admit())
	owed, _ := book.snapshot()
	require.Empty(t, owed)

	harness.fire(0)
	awaitPosts(t, poster, 1)
	races.Stop()
}
