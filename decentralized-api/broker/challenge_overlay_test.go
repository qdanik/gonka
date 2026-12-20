package broker

import (
	"testing"

	"decentralized-api/apiconfig"
	"decentralized-api/chainphase"
	"decentralized-api/mlnodelink"

	"github.com/productscience/inference/x/inference/types"
	"github.com/stretchr/testify/require"
)

type stubChallengeOverlay struct {
	self string
	ch   *types.OpenPoCChallenge
}

func (s stubChallengeOverlay) Self() string { return s.self }

func (s stubChallengeOverlay) Own(addr string) *types.OpenPoCChallenge {
	if s.ch != nil && s.ch.Target() == addr {
		return s.ch
	}
	return nil
}

func (s stubChallengeOverlay) UnderChallenge() *types.OpenPoCChallenge {
	if s.ch != nil && s.ch.Generating && s.ch.Target() == s.self {
		return s.ch
	}
	return nil
}

func testOpenCh(target string, start, finish int64, generating bool, seed ...byte) *types.OpenPoCChallenge {
	return &types.OpenPoCChallenge{
		Challenge: &types.PoCChallenge{
			Target:      target,
			StartHeight: start,
			Seed:        seed,
		},
		Finish:     finish,
		Generating: generating,
	}
}

func withOverlay(t *testing.T, o challengeOverlay) {
	t.Helper()
	prev := getChallengeOverlay()
	SetChallengeOverlay(o)
	t.Cleanup(func() { SetChallengeOverlay(prev) })
}

func TestStartPocCommand_UnderChallengeNothingPreserved(t *testing.T) {
	node := createTestNode("node-1")
	node.State.PreservedModels = map[string]bool{"m": true}
	node.State.IntendedStatus = types.HardwareNodeStatus_INFERENCE

	tracker := newPhaseTrackerWithPhase(t, types.InferencePhase)
	withOverlay(t, stubChallengeOverlay{
		self: "me",
		ch:   testOpenCh("me", 500, 900, true, 1),
	})

	b := &Broker{
		nodes:        map[string]*NodeWithState{"node-1": node},
		phaseTracker: tracker,
	}
	cmd := NewStartPocCommand()
	cmd.Execute(b)

	require.Equal(t, types.HardwareNodeStatus_POC, node.State.IntendedStatus)
	require.Equal(t, PocStatusGenerating, node.State.PocIntendedStatus)
}

func TestStartPocCommand_VoteWindowDoesNotStartGeneration(t *testing.T) {
	node := createTestNode("node-1")
	node.State.PreservedModels = map[string]bool{"m": true}
	node.State.IntendedStatus = types.HardwareNodeStatus_INFERENCE

	withOverlay(t, stubChallengeOverlay{
		self: "me",
		ch:   testOpenCh("me", 500, 900, true),
	})

	b := &Broker{
		nodes:        map[string]*NodeWithState{"node-1": node},
		phaseTracker: trackerWithCPoCValidation(t),
	}
	cmd := NewStartPocCommand()
	cmd.Execute(b)

	require.Equal(t, types.HardwareNodeStatus_INFERENCE, node.State.IntendedStatus)
}

func trackerWithCPoCValidation(t *testing.T) *chainphase.ChainPhaseTracker {
	t.Helper()
	tracker := newPhaseTrackerWithPhase(t, types.InferencePhase)
	epoch := tracker.GetCurrentEpochState()
	params := epoch.LatestEpoch.EpochParams
	tracker.Update(
		epoch.CurrentBlock,
		&types.Epoch{Index: epoch.LatestEpoch.EpochIndex, PocStartBlockHeight: epoch.LatestEpoch.PocStartBlockHeight},
		&params,
		true,
		&types.ConfirmationPoCEvent{
			Phase:                 types.ConfirmationPoCPhase_CONFIRMATION_POC_VALIDATION,
			GenerationStartHeight: 120,
		},
	)
	return tracker
}

func TestInitValidateCommand_UnderChallengeNothingPreservedInVoteWindow(t *testing.T) {
	node := createTestNode("node-1")
	node.State.PreservedModels = map[string]bool{"m": true}
	node.State.IntendedStatus = types.HardwareNodeStatus_INFERENCE

	withOverlay(t, stubChallengeOverlay{
		self: "me",
		ch:   testOpenCh("me", 500, 900, true),
	})

	b := &Broker{
		nodes:        map[string]*NodeWithState{"node-1": node},
		phaseTracker: trackerWithCPoCValidation(t),
	}
	cmd := NewInitValidateCommand()
	cmd.Execute(b)

	require.Equal(t, types.HardwareNodeStatus_POC, node.State.IntendedStatus)
	require.Equal(t, PocStatusValidating, node.State.PocIntendedStatus)
}

func TestInitValidateCommand_AfterSafetyKeepsPreserved(t *testing.T) {
	node := createTestNode("node-1")
	node.State.PreservedModels = map[string]bool{"m": true}
	node.State.IntendedStatus = types.HardwareNodeStatus_INFERENCE

	withOverlay(t, stubChallengeOverlay{
		self: "me",
		ch:   testOpenCh("me", 500, 900, false),
	})

	b := &Broker{
		nodes:        map[string]*NodeWithState{"node-1": node},
		phaseTracker: trackerWithCPoCValidation(t),
	}
	cmd := NewInitValidateCommand()
	cmd.Execute(b)

	require.Equal(t, types.HardwareNodeStatus_INFERENCE, node.State.IntendedStatus)
}

func TestInferenceUpAllCommand_NoopWhileGeneratingChallengeWork(t *testing.T) {
	node := createTestNode("node-1")
	node.State.IntendedStatus = types.HardwareNodeStatus_POC

	tracker := newPhaseTrackerWithPhase(t, types.InferencePhase)
	withOverlay(t, stubChallengeOverlay{
		self: "me",
		ch:   testOpenCh("me", 500, 900, true),
	})

	b := &Broker{
		nodes:        map[string]*NodeWithState{"node-1": node},
		phaseTracker: tracker,
	}
	cmd := NewInferenceUpAllCommand()
	cmd.Execute(b)
	require.Equal(t, types.HardwareNodeStatus_POC, node.State.IntendedStatus)
}

func TestPrefetchPocParams_UsesChallengeSeedOutsideVoteWindow(t *testing.T) {
	tracker := newPhaseTrackerWithPhase(t, types.InferencePhase)
	withOverlay(t, stubChallengeOverlay{
		self: "me",
		ch:   testOpenCh("me", 777, 2000, true, 0xab, 0xcd),
	})

	bridge := &MockBrokerChainBridge{}
	bridge.On("GetEpochPocRecipe", uint64(0)).Return(&types.QueryPocStageRecipeResponse{
		Found: true, Recipe: &types.PocStageRecipe{StageHeight: 100, Scheme: types.PocScheme_POC_SCHEME_DECODE,
			Models: []*types.PoCModelConfig{{ModelId: "m", Schemes: []*types.PocSchemeParams{types.DefaultDecodeScheme()}}}},
	}, nil)

	b := &Broker{phaseTracker: tracker, chainBridge: bridge}
	node := createTestNode("node-1")
	node.State.IntendedStatus = types.HardwareNodeStatus_POC
	node.State.PocIntendedStatus = PocStatusGenerating
	params, err := b.prefetchPocParams(*tracker.GetCurrentEpochState(), map[string]*NodeWithState{"n": node}, 800)
	require.NoError(t, err)
	require.NotNil(t, params)
	require.Equal(t, int64(777), params.startPoCBlockHeight)
	require.Equal(t, "abcd", params.startPoCBlockHash)
	require.Equal(t, types.PocScheme_POC_SCHEME_DECODE, params.scheme)
	require.Equal(t, int64(256), params.models["m"].DecodeSteps)
	require.True(t, params.epochModelsOnly)
}

func TestPrefetchPocParams_VoteWindowKeepsRegularParams(t *testing.T) {
	tracker := newPhaseTrackerWithPhase(t, types.PoCValidatePhase)
	withOverlay(t, stubChallengeOverlay{
		self: "me",
		ch:   testOpenCh("me", 777, 2000, true, 0xab, 0xcd),
	})

	bridge := &MockBrokerChainBridge{}
	bridge.On("GetBlockHash", int64(100)).Return("regular-hash", nil)
	bridge.On("GetPocStageRecipe", int64(100)).Return(&types.QueryPocStageRecipeResponse{
		Found:  true,
		Recipe: &types.PocStageRecipe{StageHeight: 100},
	}, nil)

	b := &Broker{phaseTracker: tracker, chainBridge: bridge}
	node := createTestNode("node-1")
	node.State.IntendedStatus = types.HardwareNodeStatus_POC
	node.State.PocIntendedStatus = PocStatusValidating
	params, err := b.prefetchPocParams(*tracker.GetCurrentEpochState(), map[string]*NodeWithState{"n": node}, 130)
	require.NoError(t, err)
	require.NotNil(t, params)
	require.Equal(t, int64(100), params.startPoCBlockHeight)
	require.Equal(t, "regular-hash", params.startPoCBlockHash)
	require.False(t, params.epochModelsOnly)
}

// Test flow:
// 1. A node intends PoC generation while the chain holds a challenge generating for this participant at height 500.
// 2. The broker builds the link spec twice, outside and inside the lead of the challenge finish.
// 3. The spec's stage is the challenge height and the wind-down flag is set only inside the lead.
func TestSpecFor_ChallengeStageAndWindDown(t *testing.T) {
	epochParams := &types.EpochParams{
		EpochLength:           1000,
		EpochMultiplier:       1,
		PocStageDuration:      100,
		PocExchangeDuration:   50,
		PocValidationDelay:    10,
		PocValidationDuration: 100,
	}
	withOverlay(t, stubChallengeOverlay{self: "me", ch: testOpenCh("me", 500, 900, true, 1)})
	pocParams := &pocParams{
		startPoCBlockHeight: 500,
		startPoCBlockHash:   "abcd",
		models:              map[string]apiconfig.PoCModelConfigCache{"model-a": {ModelId: "model-a", SeqLen: 128}},
	}

	specAt := func(height int64) mlnodelink.Spec {
		tracker := &chainphase.ChainPhaseTracker{}
		tracker.Update(chainphase.BlockInfo{Height: height, Hash: "h"}, &types.Epoch{Index: 1, PocStartBlockHeight: 100}, epochParams, true, nil)
		b := NewTestBroker()
		b.phaseTracker = tracker
		node := createTestNode("n1")
		node.Node.Models = map[string]ModelArgs{"model-a": {}}
		node.State.IntendedStatus = types.HardwareNodeStatus_POC
		node.State.PocIntendedStatus = PocStatusGenerating
		spec, ok := b.specFor(node, *tracker.GetCurrentEpochState(), pocParams, nil, "")
		require.True(t, ok)
		return spec
	}

	outside := specAt(800)
	require.Equal(t, mlnodelink.ModePoCGenerate, outside.Desired.Mode)
	require.Equal(t, int64(500), outside.Desired.Stage)
	require.NotNil(t, outside.Desired.PoC)
	require.False(t, outside.Desired.PoC.WindDown, "outside the lead the node keeps generating")

	inside := specAt(897)
	require.Equal(t, int64(500), inside.Desired.Stage)
	require.True(t, inside.Desired.PoC.WindDown, "inside the lead of the finish the node winds down")
}

func TestEpochState_IsPoCVoteWindow(t *testing.T) {
	validate := newPhaseTrackerWithPhase(t, types.PoCValidatePhase).GetCurrentEpochState()
	require.True(t, validate.IsPoCVoteWindow())
	inference := newPhaseTrackerWithPhase(t, types.InferencePhase).GetCurrentEpochState()
	require.False(t, inference.IsPoCVoteWindow())

	cpocVal := newPhaseTrackerWithPhase(t, types.InferencePhase).GetCurrentEpochState()
	cpocVal.ActiveConfirmationPoCEvent = &types.ConfirmationPoCEvent{
		Phase: types.ConfirmationPoCPhase_CONFIRMATION_POC_VALIDATION,
	}
	require.True(t, cpocVal.IsPoCVoteWindow())
}
