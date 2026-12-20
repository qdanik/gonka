package event_listener

import (
	"context"
	"decentralized-api/mlnodelink"
	"decentralized-api/mlnodelink/mlnodeapi"
	"decentralized-api/participant"
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/productscience/inference/testutil/keeper"

	"decentralized-api/apiconfig"
	"decentralized-api/broker"
	"decentralized-api/chainphase"

	coretypes "github.com/cometbft/cometbft/rpc/core/types"
	"github.com/productscience/inference/x/inference/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

var defaultEpochParams = types.EpochParams{
	EpochLength:           100,
	EpochShift:            0,
	EpochMultiplier:       1,
	PocStageDuration:      20,
	PocExchangeDuration:   2,
	PocValidationDelay:    2,
	PocValidationDuration: 10,
}

const integrationTestModelID = keeper.GenesisModelsTest_QWQ

var defaultReconciliationConfig = MlNodeReconciliationConfig{
	Inference: &MlNodeStageReconciliationConfig{
		BlockInterval: 50,
		TimeInterval:  60 * time.Hour,
	},
	PoC: &MlNodeStageReconciliationConfig{
		BlockInterval: 1,
		TimeInterval:  60 * time.Hour,
	},
	LastTime: time.Now(),
}

// Mock implementations using minimal interfaces
type MockOffChainValidator struct{}

func (m *MockOffChainValidator) PrepareValidationNodes() {}

func (m *MockOffChainValidator) ValidateAll(pocStartBlockHeight int64, pocStartBlockHash string) {}

func (m *MockOffChainValidator) ValidateOpenChallenges() {}

func (m *MockOffChainValidator) MaybeCaptureEarlyShare(epochState chainphase.EpochState) {}

func (m *MockOffChainValidator) SyncArtifactStoreStage(epochState chainphase.EpochState) {}

type MockOrchestratorChainBridge struct {
}

func (m MockOrchestratorChainBridge) PoCBatchesForStage(startPoCBlockHeight int64) (*types.QueryPocBatchesForStageResponse, error) {
	return &types.QueryPocBatchesForStageResponse{
		PocBatch: []types.PoCBatchesWithParticipants{
			{
				Participant: "participant-1",
				PubKey:      "pubkey-1",
				HexPubKey:   "hex-pubkey-1",
				PocBatch: []types.PoCBatch{
					{
						ParticipantAddress:       "participant-1",
						PocStageStartBlockHeight: startPoCBlockHeight,
						ReceivedAtBlockHeight:    startPoCBlockHeight + 1,
						Nonces:                   []int64{1, 2, 3},
						Dist:                     []float64{0, 0, 0},
						BatchId:                  "batch-1",
					},
				},
			},
		},
	}, nil
}

func (m MockOrchestratorChainBridge) GetBlockHash(height int64) (string, error) {
	return fmt.Sprintf("block-hash-%d", height), nil
}

func (m MockOrchestratorChainBridge) GetPocParams() (*types.PocParams, error) {
	return &types.PocParams{
		ValidationSampleSize: 200,
	}, nil
}

type MockBrokerChainBridge struct {
	mock.Mock
}

func (m *MockBrokerChainBridge) GetParticipantAddress() string {
	args := m.Called()
	return args.String(0)
}

func (m *MockBrokerChainBridge) GetHardwareNodes() (*types.QueryHardwareNodesResponse, error) {
	args := m.Called()
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*types.QueryHardwareNodesResponse), nil
}

func (m *MockBrokerChainBridge) SubmitHardwareDiff(diff *types.MsgSubmitHardwareDiff) error {
	args := m.Called(diff)
	return args.Error(0)
}

func (m *MockBrokerChainBridge) GetBlockHash(height int64) (string, error) {
	return "block-hash-" + strconv.FormatInt(height, 10), nil
}

func (m *MockBrokerChainBridge) GetGovernanceModels() (*types.QueryModelsAllResponse, error) {
	args := m.Called()
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*types.QueryModelsAllResponse), args.Error(1)
}

func (m *MockBrokerChainBridge) GetCurrentEpochGroupData() (*types.QueryCurrentEpochGroupDataResponse, error) {
	args := m.Called()
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*types.QueryCurrentEpochGroupDataResponse), args.Error(1)
}

func (m *MockBrokerChainBridge) GetEpochGroupDataByModelId(pocHeight uint64, modelId string) (*types.QueryGetEpochGroupDataResponse, error) {
	args := m.Called(pocHeight, modelId)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*types.QueryGetEpochGroupDataResponse), args.Error(1)
}

func (m *MockBrokerChainBridge) GetPreservedNodesSnapshot() (*types.QueryPreservedNodesSnapshotResponse, error) {
	args := m.Called()
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*types.QueryPreservedNodesSnapshotResponse), args.Error(1)
}

func (m *MockBrokerChainBridge) GetParams() (*types.QueryParamsResponse, error) {
	args := m.Called()
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*types.QueryParamsResponse), args.Error(1)
}

func (m *MockBrokerChainBridge) GetPocStageRecipe(stageHeight int64) (*types.QueryPocStageRecipeResponse, error) {
	args := m.Called(stageHeight)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*types.QueryPocStageRecipeResponse), args.Error(1)
}

func (m *MockBrokerChainBridge) GetEpochPocRecipe(epochIndex uint64) (*types.QueryPocStageRecipeResponse, error) {
	args := m.Called(epochIndex)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*types.QueryPocStageRecipeResponse), args.Error(1)
}

type MockRandomSeedManager struct {
	mock.Mock
	onGenerate func(epochIndex uint64)
}

func (m *MockRandomSeedManager) ChangeCurrentSeed() {
	m.Called()
}

func (m *MockRandomSeedManager) GetSeedForEpoch(epochIndex uint64) apiconfig.SeedInfo {
	m.Called()
	return apiconfig.SeedInfo{}
}

func (m *MockRandomSeedManager) RequestMoney(epochIndex uint64) {
	m.Called()
}

func (m *MockRandomSeedManager) CreateNewSeed(epochIndex uint64) (*apiconfig.SeedInfo, error) {
	m.Called(epochIndex)
	// Match the signature ListRandomSeeds returns after GenerateSeedInfo so
	// confirmSeedLocally can succeed the same way production restore does.
	return &apiconfig.SeedInfo{
		Seed:       1,
		EpochIndex: epochIndex,
		Signature:  integrationTestSeedSignature,
	}, nil
}

func (m *MockRandomSeedManager) GenerateSeedInfo(epochIndex uint64) {
	m.Called(epochIndex)
	if m.onGenerate != nil {
		m.onGenerate(epochIndex)
	}
}

type MockQueryClient struct {
	mock.Mock
	listRandomSeedsCalls atomic.Int64
	mu                   sync.Mutex
	submittedByEpoch     map[uint64]*types.RandomSeed
}

func (m *MockQueryClient) EpochInfo(ctx context.Context, req *types.QueryEpochInfoRequest, opts ...grpc.CallOption) (*types.QueryEpochInfoResponse, error) {
	args := m.Called(ctx, req)
	return args.Get(0).(*types.QueryEpochInfoResponse), args.Error(1)
}

func (m *MockQueryClient) Params(ctx context.Context, req *types.QueryParamsRequest, opts ...grpc.CallOption) (*types.QueryParamsResponse, error) {
	args := m.Called(ctx, req)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*types.QueryParamsResponse), args.Error(1)
}

func (m *MockQueryClient) DevshardApprovedVersions(ctx context.Context, req *types.QueryDevshardApprovedVersionsRequest, opts ...grpc.CallOption) (*types.QueryDevshardApprovedVersionsResponse, error) {
	args := m.Called(ctx, req)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(*types.QueryDevshardApprovedVersionsResponse), args.Error(1)
}

func (m *MockQueryClient) OpenPoCChallenges(ctx context.Context, req *types.QueryOpenPoCChallengesRequest, opts ...grpc.CallOption) (*types.QueryOpenPoCChallengesResponse, error) {
	return &types.QueryOpenPoCChallengesResponse{}, nil
}

const integrationTestSeedParticipant = "some-address"
const integrationTestSeedSignature = "integration-test-seed-signature"

// ListRandomSeeds is not testify-expectation based: ensureSeedSubmitted runs
// asynchronously and can race ExpectedCalls = nil in setLatestEpoch.
// After GenerateSeedInfo, the seed becomes visible here so later ensures take
// the confirm path and stop resubmitting (same shape as production).
func (m *MockQueryClient) ListRandomSeeds(ctx context.Context, req *types.QueryRandomSeedsRequest, opts ...grpc.CallOption) (*types.QueryRandomSeedsResponse, error) {
	m.listRandomSeedsCalls.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if seed, ok := m.submittedByEpoch[req.EpochIndex]; ok {
		return &types.QueryRandomSeedsResponse{Seeds: []*types.RandomSeed{seed}}, nil
	}
	return &types.QueryRandomSeedsResponse{}, nil
}

func (m *MockQueryClient) markSeedSubmitted(epochIndex uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.submittedByEpoch == nil {
		m.submittedByEpoch = make(map[uint64]*types.RandomSeed)
	}
	m.submittedByEpoch[epochIndex] = &types.RandomSeed{
		Participant: integrationTestSeedParticipant,
		EpochIndex:  epochIndex,
		Signature:   integrationTestSeedSignature,
	}
}

// Test setup helpers

type IntegrationTestSetup struct {
	Dispatcher      *OnNewBlockDispatcher
	NodeBroker      *broker.Broker
	PhaseTracker    *chainphase.ChainPhaseTracker
	Link            *testLink
	MockChainBridge *MockBrokerChainBridge
	MockQueryClient *MockQueryClient
	MockSeedManager *MockRandomSeedManager
	EpochParams     *types.EpochParams
}

func createIntegrationTestSetup(reconcilialtionConfig *MlNodeReconciliationConfig, params *types.EpochParams) *IntegrationTestSetup {
	// Disable model enforcement in tests
	os.Setenv("ENFORCED_MODEL_ID", "disabled")

	mockQueryClient := &MockQueryClient{}
	mockSeedManager := &MockRandomSeedManager{
		onGenerate: func(epochIndex uint64) {
			mockQueryClient.markSeedSubmitted(epochIndex)
		},
	}

	phaseTracker := &chainphase.ChainPhaseTracker{}

	link := newTestLink()

	// Create real broker with mocked chain bridge
	mockChainBridge := &MockBrokerChainBridge{}
	participantInfo := participant.CosmosInfo{
		Address: "some-address",
		PubKey:  "some-pub-key",
	}
	mockConfigManager := &apiconfig.ConfigManager{}
	nodeBroker := broker.NewBroker(mockChainBridge, phaseTracker, &participantInfo, "http://localhost:8080/poc", link, mlnodeapi.NewTransports(), mockConfigManager)

	// Mock status function
	mockStatusFunc := func() (*coretypes.ResultStatus, error) {
		return &coretypes.ResultStatus{
			SyncInfo: coretypes.SyncInfo{CatchingUp: false},
		}, nil
	}

	mockSetHeightFunc := func(height int64) error {
		return nil
	}

	var paramsToReturn *types.EpochParams = &defaultEpochParams
	if params != nil {
		paramsToReturn = params
	}

	// Setup default mock behaviors
	mockChainBridge.On("GetHardwareNodes").Return(&types.QueryHardwareNodesResponse{Nodes: &types.HardwareNodes{HardwareNodes: []*types.HardwareNode{}}}, nil)
	mockChainBridge.On("GetParticipantAddress").Return("some-address")
	mockChainBridge.On("SubmitHardwareDiff", mock.Anything).Return(nil)
	mockChainBridge.On("GetGovernanceModels").Return(&types.QueryModelsAllResponse{
		Model: keeper.GenesisModelsTestList(),
	}, nil)
	mockChainBridge.On("GetCurrentEpochGroupData").Return(&types.QueryCurrentEpochGroupDataResponse{
		EpochGroupData: types.EpochGroupData{
			PocStartBlockHeight: 100,
			SubGroupModels:      []string{integrationTestModelID},
		},
	}, nil)
	mockChainBridge.On("GetEpochGroupDataByModelId", mock.AnythingOfType("uint64"), "").Return(&types.QueryGetEpochGroupDataResponse{
		EpochGroupData: types.EpochGroupData{
			PocStartBlockHeight: 100,
			SubGroupModels:      []string{integrationTestModelID},
		},
	}, nil)
	mockChainBridge.On("GetEpochGroupDataByModelId", mock.AnythingOfType("uint64"), integrationTestModelID).Return(&types.QueryGetEpochGroupDataResponse{
		EpochGroupData: types.EpochGroupData{
			ModelSnapshot: &types.Model{Id: integrationTestModelID},
			ValidationWeights: []*types.ValidationWeight{
				{
					MemberAddress: "some-address",
					MlNodes: []*types.MLNodeInfo{
						{NodeId: "node-1"},
						{NodeId: "node-2"},
					},
				},
			},
		},
	}, nil)
	mockChainBridge.On("GetParams").Return(&types.QueryParamsResponse{
		Params: types.Params{
			PocParams: &types.PocParams{
				Models: []*types.PoCModelConfig{
					{
						ModelId: integrationTestModelID,
						SeqLen:  256,
					},
				},
			},
		},
	}, nil)
	mockChainBridge.On("GetPocStageRecipe", mock.Anything).Return(&types.QueryPocStageRecipeResponse{
		Found: true,
		Recipe: &types.PocStageRecipe{
			Scheme: types.PocScheme_POC_SCHEME_PREFILL,
			Models: []*types.PoCModelConfig{
				{ModelId: integrationTestModelID, SeqLen: 256},
			},
		},
	}, nil)
	mockChainBridge.On("GetPreservedNodesSnapshot", mock.Anything).Return(&types.QueryPreservedNodesSnapshotResponse{Found: false}, nil)

	mockQueryClient.On("EpochInfo", mock.Anything, mock.Anything).Return(&types.QueryEpochInfoResponse{
		Params: types.Params{
			EpochParams: paramsToReturn,
		},
		// Empty epoch for now
		LatestEpoch: types.Epoch{},
	}, nil)

	// Setup mock for Params method
	validationParams := &types.ValidationParams{
		TimestampExpiration: 10,
		TimestampAdvance:    10,
	}
	mockQueryClient.On("Params", mock.Anything, mock.Anything).Return(&types.QueryParamsResponse{
		Params: types.Params{
			ValidationParams: validationParams,
		},
	}, nil)

	// Setup mock expectations for RandomSeedManager
	mockSeedManager.On("ChangeCurrentSeed").Return()
	mockSeedManager.On("RequestMoney").Return()
	mockSeedManager.On("GenerateSeedInfo", mock.AnythingOfType("uint64")).Return()
	mockSeedManager.On("CreateNewSeed", mock.AnythingOfType("uint64")).Return()
	mockSeedManager.On("GetSeedForEpoch").Return(apiconfig.SeedInfo{})

	var finalReconciliationConfig MlNodeReconciliationConfig
	if reconcilialtionConfig == nil {
		finalReconciliationConfig = defaultReconciliationConfig
	} else {
		finalReconciliationConfig = *reconcilialtionConfig
	}
	mockOffChainValidator := &MockOffChainValidator{}

	dispatcher := NewOnNewBlockDispatcher(
		nodeBroker,
		mockOffChainValidator,
		mockQueryClient,
		phaseTracker,
		mockStatusFunc,
		mockSetHeightFunc,
		mockSeedManager,
		finalReconciliationConfig,
		mockConfigManager,
	)

	return &IntegrationTestSetup{
		Dispatcher:      dispatcher,
		NodeBroker:      nodeBroker,
		PhaseTracker:    phaseTracker,
		Link:            link,
		MockChainBridge: mockChainBridge,
		MockQueryClient: mockQueryClient,
		MockSeedManager: mockSeedManager,
		EpochParams:     paramsToReturn,
	}
}

func (setup *IntegrationTestSetup) addTestNode(nodeId string, port int) {
	node := apiconfig.InferenceNodeConfig{
		Id:               nodeId,
		Host:             "localhost",
		InferenceSegment: "/inference",
		InferencePort:    port - 1, // Use different ports to distinguish nodes
		PoCSegment:       "/poc",
		PoCPort:          port,
		MaxConcurrent:    1,
		Models: map[string]apiconfig.ModelConfig{
			keeper.GenesisModelsTest_QWQ: {Args: []string{}},
		},
		Hardware: []apiconfig.Hardware{
			{Type: "GPU", Count: 1},
		},
	}

	responseChan := setup.NodeBroker.LoadNodeToBroker(&node)

	// Wait for the node to be loaded
	response := <-responseChan
	if response.Error != nil || response.Node == nil {
		panic(fmt.Sprintf("failed to register node %s: %v", nodeId, response.Error))
	}
}

func (setup *IntegrationTestSetup) advanceBlockHeight(blockHeight int64) {
	resp, err := setup.MockQueryClient.EpochInfo(context.Background(), &types.QueryEpochInfoRequest{})
	if err != nil {
		panic(err)
	}

	setup.setLatestEpoch(blockHeight, resp.LatestEpoch)
}

func (setup *IntegrationTestSetup) setLatestEpoch(blockHeight int64, epoch types.Epoch) {
	setup.MockQueryClient.ExpectedCalls = nil
	setup.MockQueryClient.On("EpochInfo", mock.Anything, mock.Anything).Return(&types.QueryEpochInfoResponse{
		BlockHeight: blockHeight,
		Params: types.Params{
			EpochParams: setup.EpochParams,
		},
		LatestEpoch: epoch,
	}, nil)
	// Re-add Params mock
	setup.MockQueryClient.On("Params", mock.Anything, mock.Anything).Return(&types.QueryParamsResponse{
		Params: types.Params{
			ValidationParams: &types.ValidationParams{
				TimestampExpiration: 10,
				TimestampAdvance:    10,
			},
		},
	}, nil)
}

func (setup *IntegrationTestSetup) transitionChainStateToNextEpoch(blockHeight int64) {
	epochInfo, err := setup.MockQueryClient.EpochInfo(context.Background(), &types.QueryEpochInfoRequest{})
	if err != nil || epochInfo == nil {
		panic(fmt.Sprintf("Failed to get epoch info: %v", err))
	}

	newEpoch := types.Epoch{
		Index:               epochInfo.LatestEpoch.Index + 1,
		PocStartBlockHeight: blockHeight,
	}

	setup.setLatestEpoch(blockHeight, newEpoch)
}

func (setup *IntegrationTestSetup) setNodeAdminState(nodeId string, enabled bool) error {
	response := make(chan error, 1)
	err := setup.NodeBroker.QueueMessage(broker.SetNodeAdminStateCommand{
		NodeId:   nodeId,
		Enabled:  enabled,
		Response: response,
	})
	if err != nil {
		return err
	}
	return <-response
}

func (setup *IntegrationTestSetup) simulateBlock(height int64) error {
	// Now call to chain mock will return new blockHeight
	setup.advanceBlockHeight(height)

	blockInfo := chainphase.BlockInfo{
		Height: height,
		Hash:   fmt.Sprintf("hash-%d", height),
	}
	err := setup.Dispatcher.ProcessNewBlock(context.Background(), blockInfo)
	setup.waitForSeedEnsureIdle()
	return err
}

func (setup *IntegrationTestSetup) waitForSeedEnsureIdle() {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !setup.Dispatcher.seedEnsureInFlight.Load() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (setup *IntegrationTestSetup) assertNode(nodeId string, assertion func(n broker.NodeResponse)) {
	nodes, err := setup.NodeBroker.GetNodes()
	if err != nil {
		panic(err)
	}

	for _, node := range nodes {
		if node.Node.Id == nodeId {
			assertion(node)
			return
		}
	}
}

func (setup *IntegrationTestSetup) waitForHardwareStatus(t *testing.T, nodeId string, expected types.HardwareNodeStatus) {
	t.Helper()
	setup.Link.waitFor(t, nodeId+" to report "+expected.String(), func() bool {
		status, ok := setup.Link.Status(mlnodelink.NodeID(nodeId))
		return ok && status.HardwareStatus() == expected
	})
}

func testreconcilialtionConfig(blockInterval int) MlNodeReconciliationConfig {
	return MlNodeReconciliationConfig{
		Inference: &MlNodeStageReconciliationConfig{
			BlockInterval: blockInterval,
			TimeInterval:  60 * time.Minute,
		},
		PoC: &MlNodeStageReconciliationConfig{
			BlockInterval: 1,
			TimeInterval:  60 * time.Minute,
		},
		LastTime:        time.Now(),
		LastBlockHeight: 0,
	}
}

// Test flow:
// 1. Two nodes register and nothing is stated to the link until the chain is synced.
// 2. The inference reconciliation interval of blocks passes.
// 3. Both nodes are stated in inference mode and report INFERENCE.
func TestInferenceReconciliation(t *testing.T) {
	epochParams := defaultEpochParams
	reconciliationConfig := testreconcilialtionConfig(5)
	setup := createIntegrationTestSetup(&reconciliationConfig, &epochParams)

	setup.addTestNode("node-1", 8081)
	setup.addTestNode("node-2", 8082)

	for _, id := range []string{"node-1", "node-2"} {
		setup.assertNode(id, func(n broker.NodeResponse) {
			require.Equal(t, types.HardwareNodeStatus_UNKNOWN, n.State.HardwareStatus())
			require.Equal(t, types.HardwareNodeStatus_UNKNOWN, n.State.IntendedStatus)
		})
		require.Empty(t, setup.Link.modes(id))
	}

	for i := int64(1); i <= int64(reconciliationConfig.Inference.BlockInterval); i++ {
		require.NoError(t, setup.simulateBlock(i))
	}

	for _, id := range []string{"node-1", "node-2"} {
		setup.Link.waitForModes(t, id, mlnodelink.ModeInference)
		setup.waitForHardwareStatus(t, id, types.HardwareNodeStatus_INFERENCE)
		setup.assertNode(id, func(n broker.NodeResponse) {
			require.Equal(t, types.HardwareNodeStatus_INFERENCE, n.State.IntendedStatus)
		})
	}
}

// Test flow:
// 1. Two nodes reach inference, then the next epoch starts and both are stated for PoC generation.
// 2. Blocks of the PoC stage pass without a new statement.
// 3. The validation stage states validation and the end of validation states inference again.
func TestRegularPocScenario(t *testing.T) {
	epochParams := defaultEpochParams
	setup := createIntegrationTestSetup(nil, &epochParams)

	setup.addTestNode("node-1", 8081)
	setup.addTestNode("node-2", 8082)
	nodes := []string{"node-1", "node-2"}

	var i int64 = 1
	inferenceReconcileHeight := int64(defaultReconciliationConfig.Inference.BlockInterval)
	for i <= inferenceReconcileHeight {
		require.NoError(t, setup.simulateBlock(i))
		i++
	}
	for _, id := range nodes {
		setup.waitForHardwareStatus(t, id, types.HardwareNodeStatus_INFERENCE)
		setup.Link.waitForModes(t, id, mlnodelink.ModeInference)
	}

	for i < setup.EpochParams.EpochLength {
		require.NoError(t, setup.simulateBlock(i))
		for _, id := range nodes {
			require.Equal(t, []mlnodelink.Mode{mlnodelink.ModeInference}, setup.Link.modes(id), "PoC was stated early. i = %d", i)
		}
		i++
	}

	setup.transitionChainStateToNextEpoch(i)
	require.NoError(t, setup.simulateBlock(i))

	for _, id := range nodes {
		setup.Link.waitForModes(t, id, mlnodelink.ModeInference, mlnodelink.ModePoCGenerate)
		setup.assertNode(id, func(n broker.NodeResponse) {
			require.Equal(t, types.HardwareNodeStatus_POC, n.State.HardwareStatus())
			require.Equal(t, types.HardwareNodeStatus_POC, n.State.IntendedStatus)
		})
	}

	pocGenEnd := setup.EpochParams.EpochLength + setup.EpochParams.GetEndOfPoCStage()
	for i < pocGenEnd {
		require.NoError(t, setup.simulateBlock(i))
		for _, id := range nodes {
			require.Equal(t, []mlnodelink.Mode{mlnodelink.ModeInference, mlnodelink.ModePoCGenerate}, setup.Link.modes(id), "i = %d", i)
		}
		i++
	}
	require.GreaterOrEqual(t, setup.MockQueryClient.listRandomSeedsCalls.Load(), int64(1),
		"seed ensure should query ListRandomSeeds at least once during PoC window")

	pocValEnd := i + setup.EpochParams.PocValidationDelay + setup.EpochParams.PocValidationDuration
	for i < pocValEnd {
		require.NoError(t, setup.simulateBlock(i))
		i++
	}
	for _, id := range nodes {
		setup.Link.waitForModes(t, id, mlnodelink.ModeInference, mlnodelink.ModePoCGenerate, mlnodelink.ModePoCValidate)
	}

	require.NoError(t, setup.simulateBlock(i))
	for _, id := range nodes {
		setup.Link.waitForModes(t, id, mlnodelink.ModeInference, mlnodelink.ModePoCGenerate, mlnodelink.ModePoCValidate, mlnodelink.ModeInference)
		setup.waitForHardwareStatus(t, id, types.HardwareNodeStatus_INFERENCE)
		setup.assertNode(id, func(n broker.NodeResponse) {
			assert.Equal(t, types.HardwareNodeStatus_INFERENCE, n.State.IntendedStatus)
		})
	}
}

// Test flow:
// 1. A node reaches inference at its first address.
// 2. The node is updated to another host and ports.
// 3. The next PoC is stated with the new control address.
func TestNodeUpdateSwitchesPocAddresses(t *testing.T) {
	reconciliationConfig := testreconcilialtionConfig(4)
	epochParams := defaultEpochParams
	setup := createIntegrationTestSetup(&reconciliationConfig, &epochParams)

	const (
		nodeID      = "node-1"
		initialPort = 8091
	)

	setup.addTestNode(nodeID, initialPort)

	var height int64 = 1
	for height <= int64(reconciliationConfig.Inference.BlockInterval) {
		require.NoError(t, setup.simulateBlock(height))
		height++
	}
	setup.Link.waitForModes(t, nodeID, mlnodelink.ModeInference)

	nodes, err := setup.NodeBroker.GetNodes()
	require.NoError(t, err)
	require.Equal(t, 1, len(nodes))
	originalNode := nodes[0].Node

	oldPocURL := fmt.Sprintf("http://%s:%d%s", originalNode.Host, originalNode.PoCPort, originalNode.PoCSegment)
	spec, ok := setup.Link.spec(nodeID)
	require.True(t, ok)
	require.Equal(t, oldPocURL, spec.Endpoint.ControlURL)

	updatedHost := "node1-updated-host"
	updatedPocPort := 18082
	updatedConfig := apiconfig.InferenceNodeConfig{
		Id:               nodeID,
		Host:             updatedHost,
		InferenceSegment: originalNode.InferenceSegment,
		InferencePort:    18081,
		PoCSegment:       originalNode.PoCSegment,
		PoCPort:          updatedPocPort,
		MaxConcurrent:    originalNode.MaxConcurrent,
		Models:           make(map[string]apiconfig.ModelConfig),
		Hardware:         originalNode.Hardware,
	}
	for modelID, args := range originalNode.Models {
		updatedConfig.Models[modelID] = apiconfig.ModelConfig{Args: args.Args}
	}

	updateCmd := broker.NewUpdateNodeCommand(updatedConfig)
	require.NoError(t, setup.NodeBroker.QueueMessage(updateCmd))
	updateResp := <-updateCmd.Response
	require.NotNil(t, updateResp)
	require.Nil(t, updateResp.Error)

	for height <= int64(setup.EpochParams.EpochLength) {
		if height == int64(setup.EpochParams.EpochLength) {
			setup.transitionChainStateToNextEpoch(height)
		}
		require.NoError(t, setup.simulateBlock(height))
		height++
	}

	newPocURL := fmt.Sprintf("http://%s:%d%s", updatedHost, updatedPocPort, originalNode.PoCSegment)
	setup.Link.waitFor(t, "the PoC to be stated at the updated address", func() bool {
		spec, ok := setup.Link.spec(nodeID)
		return ok && spec.Desired.Mode == mlnodelink.ModePoCGenerate && spec.Endpoint.ControlURL == newPocURL
	})
}

// Test flow:
// 1. Two nodes reach inference and the first is disabled before the next epoch.
// 2. The next epoch's PoC stage and validation pass.
// 3. Only the enabled node was stated for PoC and both are stated for inference at the end.
func TestNodeDisableScenario_Integration(t *testing.T) {
	reconciliationConfig := testreconcilialtionConfig(5)
	epochParams := &types.EpochParams{
		EpochLength:           100,
		EpochShift:            0,
		EpochMultiplier:       1,
		PocStageDuration:      20,
		PocExchangeDuration:   2,
		PocValidationDelay:    2,
		PocValidationDuration: 10,
	}
	setup := createIntegrationTestSetup(&reconciliationConfig, epochParams)

	setup.addTestNode("node-1", 8081)
	setup.addTestNode("node-2", 8082)

	require.NoError(t, setup.setNodeAdminState("node-1", false))

	setup.assertNode("node-1", func(n broker.NodeResponse) {
		require.Equal(t, false, n.State.AdminState.Enabled)
		require.Equal(t, uint64(0), n.State.AdminState.Epoch)
	})
	setup.assertNode("node-2", func(n broker.NodeResponse) {
		require.Equal(t, true, n.State.AdminState.Enabled)
		require.Equal(t, uint64(0), n.State.AdminState.Epoch)
	})

	latestEpoch := types.Epoch{
		Index:               1,
		PocStartBlockHeight: epochParams.EpochLength,
	}

	var i = setup.EpochParams.EpochLength
	setup.setLatestEpoch(i, latestEpoch)
	ec := types.NewEpochContext(latestEpoch, *setup.EpochParams)

	for i < 2*setup.EpochParams.EpochLength {
		require.NoError(t, setup.simulateBlock(i))
		if ec.IsStartOfPocStage(i) {
			setup.Link.waitFor(t, "node-2 to be stated for PoC", func() bool {
				spec, ok := setup.Link.spec("node-2")
				return ok && spec.Desired.Mode == mlnodelink.ModePoCGenerate
			})
		}
		if ec.IsEndOfPoCValidationStage(i) {
			setup.Link.waitFor(t, "node-2 to return to inference", func() bool {
				spec, ok := setup.Link.spec("node-2")
				return ok && spec.Desired.Mode == mlnodelink.ModeInference
			})
		}
		i++
	}

	require.NotContains(t, setup.Link.modes("node-1"), mlnodelink.ModePoCGenerate, "disabled node-1 must not be stated for PoC")
	require.Contains(t, setup.Link.modes("node-2"), mlnodelink.ModePoCGenerate, "enabled node-2 must be stated for PoC")
	setup.assertNode("node-1", func(n broker.NodeResponse) {
		require.Equal(t, types.HardwareNodeStatus_INFERENCE, n.State.HardwareStatus())
	})
}

// Test flow:
// 1. Node-1 is disabled and the first PoC runs on node-2 only.
// 2. Node-1 is enabled during inference and reaches inference.
// 3. The next PoC is stated for both nodes.
func TestNodeEnableScenario_Integration(t *testing.T) {
	reconciliationConfig := testreconcilialtionConfig(4)
	setup := createIntegrationTestSetup(&reconciliationConfig, nil)

	setup.addTestNode("node-1", 8081)
	setup.addTestNode("node-2", 8082)

	require.NoError(t, setup.setNodeAdminState("node-1", false))

	setup.transitionChainStateToNextEpoch(100)
	require.NoError(t, setup.simulateBlock(100))

	setup.Link.waitForModes(t, "node-2", mlnodelink.ModePoCGenerate)
	setup.assertNode("node-2", func(n broker.NodeResponse) {
		require.Equal(t, types.HardwareNodeStatus_POC, n.State.HardwareStatus())
	})
	require.NotContains(t, setup.Link.modes("node-1"), mlnodelink.ModePoCGenerate, "disabled node-1 must not be stated for PoC")
	setup.assertNode("node-1", func(n broker.NodeResponse) {
		require.Equal(t, types.HardwareNodeStatus_INFERENCE, n.State.HardwareStatus())
	})

	require.NoError(t, setup.setNodeAdminState("node-1", true))

	var i = int64(150)
	for i < int64(150+reconciliationConfig.Inference.BlockInterval) {
		require.NoError(t, setup.simulateBlock(i))
		i++
	}
	for _, id := range []string{"node-1", "node-2"} {
		setup.waitForHardwareStatus(t, id, types.HardwareNodeStatus_INFERENCE)
	}

	setup.transitionChainStateToNextEpoch(200)
	require.NoError(t, setup.simulateBlock(200))

	for _, id := range []string{"node-1", "node-2"} {
		setup.Link.waitFor(t, id+" to be stated for PoC", func() bool {
			spec, ok := setup.Link.spec(id)
			return ok && spec.Desired.Mode == mlnodelink.ModePoCGenerate
		})
		setup.waitForHardwareStatus(t, id, types.HardwareNodeStatus_POC)
	}
}

// Test flow:
// 1. Two nodes start with no statement to the link.
// 2. The PoC epoch starts and then the PoC, validation and inference blocks pass.
// 3. Both nodes are stated for PoC generation, then validation, then inference.
func TestFullEpochTransitionWithPocCommands_Integration(t *testing.T) {
	setup := createIntegrationTestSetup(nil, nil)

	setup.addTestNode("node-1", 8081)
	setup.addTestNode("node-2", 8082)
	nodes := []string{"node-1", "node-2"}
	for _, id := range nodes {
		require.Empty(t, setup.Link.modes(id))
	}

	setup.transitionChainStateToNextEpoch(100)
	require.NoError(t, setup.simulateBlock(100))
	for _, id := range nodes {
		setup.Link.waitForModes(t, id, mlnodelink.ModePoCGenerate)
	}

	require.NoError(t, setup.simulateBlock(120))
	require.NoError(t, setup.simulateBlock(122))
	for _, id := range nodes {
		setup.Link.waitForModes(t, id, mlnodelink.ModePoCGenerate, mlnodelink.ModePoCValidate)
	}

	require.NoError(t, setup.simulateBlock(132))
	for _, id := range nodes {
		setup.Link.waitForModes(t, id, mlnodelink.ModePoCGenerate, mlnodelink.ModePoCValidate, mlnodelink.ModeInference)
	}
}

// Test flow:
// 1. Two nodes register and the PoC epoch starts.
// 2. Blocks of the PoC stage pass, including the PoC reconciliation interval.
// 3. Both nodes are stated for PoC once and stay generating.
func TestPoCRetry(t *testing.T) {
	params := types.EpochParams{
		EpochLength:           100,
		EpochShift:            0,
		EpochMultiplier:       1,
		PocStageDuration:      20,
		PocExchangeDuration:   2,
		PocValidationDelay:    2,
		PocValidationDuration: 10,
	}
	reconciliationConfig := testreconcilialtionConfig(2)
	setup := createIntegrationTestSetup(&reconciliationConfig, &params)

	setup.addTestNode("node-1", 8081)
	setup.addTestNode("node-2", 8082)
	nodes := []string{"node-1", "node-2"}

	var i = params.EpochLength
	setup.transitionChainStateToNextEpoch(i)
	require.NoError(t, setup.simulateBlock(i))
	i++

	for _, id := range nodes {
		setup.Link.waitForModes(t, id, mlnodelink.ModePoCGenerate)
		setup.waitForHardwareStatus(t, id, types.HardwareNodeStatus_POC)
	}

	for i < params.EpochLength+params.GetEndOfPoCStage() {
		require.NoError(t, setup.simulateBlock(i))
		for _, id := range nodes {
			require.Equal(t, []mlnodelink.Mode{mlnodelink.ModePoCGenerate}, setup.Link.modes(id), "i = %d", i)
		}
		i++
	}
	for _, id := range nodes {
		setup.assertNode(id, func(n broker.NodeResponse) {
			require.Equal(t, types.HardwareNodeStatus_POC, n.State.HardwareStatus())
		})
	}
}
