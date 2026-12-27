package engine

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"

	"common/completionapi"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"devshard/cmd/gateway/chain"
	"devshard/cmd/gateway/config"
	"devshard/types"
)

const (
	cutChunk   = `data: {"choices":[{"index":0,"delta":{"content":"Hi"},"finish_reason":null}]}`
	endedChunk = `data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}`
)

func finishOver(t *testing.T, lines ...string) []byte {
	t.Helper()
	payload, err := json.Marshal(completionapi.SerializedStreamedResponse{Events: lines})
	require.NoError(t, err)
	sum := sha256.Sum256(payload)
	finishTx, err := proto.Marshal(&types.DevshardTx{Tx: &types.DevshardTx_FinishInference{FinishInference: &types.MsgFinishInference{ResponseHash: sum[:]}}})
	require.NoError(t, err)
	return finishTx
}

func runSignedAttempt(t *testing.T, finishTx []byte, lines ...string) (AttemptOutcome, *atomic.Int32) {
	t.Helper()
	releases := &atomic.Int32{}
	chunks := make([]string, len(lines))
	for i, line := range lines {
		chunks[i] = line + "\n\n"
	}
	dispatch := &fakeDispatcher{receipt: true, chunks: chunks, response: heldFinishResponse{fakeResponse: fakeResponse{confirmed: true, finishTx: finishTx}, releases: releases}}
	fixture := newAttemptFixture(dispatch, &fakeClassifier{})
	fixture.spec.Classifier = newTestClassifier(false, nil)

	runAttempt(context.Background(), fixture.spec)

	return *doneEvent(t, fixture.drain()).Outcome, releases
}

// Test flow:
//  1. Run an attempt over a cut stream whose reply carries a Finish over those bytes.
//  2. Assert it claims a miss with the whole stream and the Finish held, even once the Finish has applied.
//  3. Settle the plan and assert a refused claim posts no execution vote and the Finish is released once.
func TestACutAnswerTheHostSignedIsClaimedAsAMiss(t *testing.T) {
	outcome, releases := runSignedAttempt(t, finishOver(t, cutChunk), cutChunk)

	require.True(t, outcome.claimsMiss(), "terminal %v", outcome.Terminal)
	require.True(t, outcome.MissProof.Unfinished)
	require.Equal(t, MissProofWhole, outcome.MissProof.completeness())
	require.Zero(t, releases.Load(), "the Finish is held until the claim is posted")

	outcome.Nonce, outcome.NonceFinished, outcome.FinishApplied = 7, true, true
	plan := race(outcome).TimeoutPlan()
	require.Len(t, plan, 1, "an applied Finish must not hide the claim")
	require.Equal(t, SettleByMissClaim, plan[0].Kind)
	require.True(t, plan[0].Post)

	handler := &scriptedTimeoutHandler{}
	settleEvents(race(outcome), &SessionTimeouts{handler: handler})
	require.Equal(t, 1, handler.missCalls)
	require.Zero(t, handler.calls)
	require.Zero(t, releases.Load(), "posting the claim settles the Finish, not the plan")
	race(outcome).releaseHeldFinishes()
	require.Equal(t, int32(1), releases.Load())
}

// Test flow:
//  1. Run an attempt for a complete answer, a hash mismatch, evidence past the cap and a reply with no Finish.
//  2. Assert none claims a miss and each releases its Finish once.
func TestAnAnswerThatCannotBeClaimedReleasesItsFinish(t *testing.T) {
	long := `data: {"choices":[{"index":0,"delta":{"content":"` + strings.Repeat("a", maxMissProofBytes) + `"}}]}`
	cases := []struct {
		name     string
		finishTx []byte
		lines    []string
	}{
		{"complete answer", finishOver(t, cutChunk, endedChunk, "data: [DONE]"), []string{cutChunk, endedChunk, "data: [DONE]"}},
		{"ended without done", finishOver(t, cutChunk, endedChunk), []string{cutChunk, endedChunk}},
		{"the host signed more than arrived", finishOver(t, cutChunk, endedChunk), []string{cutChunk}},
		{"evidence past the cap", finishOver(t, cutChunk, long), []string{cutChunk, long}},
		{"no finish", nil, []string{cutChunk}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			outcome, releases := runSignedAttempt(t, testCase.finishTx, testCase.lines...)

			require.False(t, outcome.claimsMiss())
			require.Equal(t, int32(1), releases.Load())
		})
	}
}

// Test flow:
//  1. Retain a cut stream in a classifier.
//  2. Ask for the proof under each terminal a cut answer can end in.
//  3. Assert each keeps an unfinished proof that claims a miss.
func TestEveryTerminalACutAnswerEndsInKeepsItsEvidence(t *testing.T) {
	for _, terminal := range []Terminal{TerminalWon, TerminalLost, TerminalEmptyStream, TerminalBurnEmpty} {
		classifier := newTestClassifier(false, nil)
		classifier.Classify([]byte(cutChunk + "\n\n"))
		proof := (&attemptState{terminal: terminal}).missProof(AttemptSpec{Classifier: classifier})

		require.NotNil(t, proof, "terminal %v", terminal)
		require.True(t, proof.Unfinished)
		require.True(t, AttemptOutcome{Terminal: terminal, MissProof: proof}.claimsMiss())
	}
}

// Test flow:
//  1. Give a coordinator a chain phase and PoC mode per case.
//  2. Apply the terminal event of an attempt holding an unfinished proof.
//  3. Assert the claim is dropped and the Finish released only for an inference-phase attempt while proofs are generated.
func TestAnAnswerCutWhileTheChainGeneratesProofsIsNotClaimed(t *testing.T) {
	cases := []struct {
		name        string
		snapshot    chain.PhaseSnapshot
		mode        string
		inInference bool
		claimed     bool
	}{
		{"inference phase", chain.PhaseSnapshot{}, config.PoCModeRelaxed, true, true},
		{"generation, relaxed", chain.PhaseSnapshot{EpochPhase: chain.EpochPhasePoCGenerate}, config.PoCModeRelaxed, true, false},
		{"generation, strict", chain.PhaseSnapshot{EpochPhase: chain.EpochPhasePoCGenerate}, "", true, false},
		{"confirmation generation", chain.PhaseSnapshot{ConfirmationPoCPhase: chain.ConfirmationPoCGeneration}, "", true, false},
		{"started during the bypass", chain.PhaseSnapshot{EpochPhase: chain.EpochPhasePoCGenerate}, config.PoCModeRelaxed, false, true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fixture := newRaceFixture(settledPolicy(), 1)
			fixture.deps.Snapshots = stubSnapshots{snapshot: testCase.snapshot}
			fixture.deps.Modes = config.Modes{PoCMode: testCase.mode}
			attempt := &liveAttempt{nonce: 7, participant: "host-0", inInference: testCase.inInference, cancel: func() {}}
			coordinator := pausedCoordinator(fixture, 1, attempt)
			releases := &atomic.Int32{}
			outcome := &AttemptOutcome{Terminal: TerminalWon, MissProof: &MissProof{Unfinished: true, releaseFinish: func() { releases.Add(1) }}}

			coordinator.apply(AttemptEvent{Kind: AttemptDone, Nonce: attempt.nonce, Outcome: outcome})

			require.Same(t, outcome, attempt.outcome)
			require.Equal(t, testCase.claimed, attempt.outcome.claimsMiss())
			if !testCase.claimed {
				require.Equal(t, int32(1), releases.Load())
			}
		})
	}
}
