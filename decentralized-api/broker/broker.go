package broker

import (
	"common/logging"
	"context"
	"decentralized-api/apiconfig"
	"decentralized-api/chainphase"
	"decentralized-api/cosmosclient"
	"decentralized-api/mlnodelink"
	"decentralized-api/mlnodelink/mlnodeapi"
	"decentralized-api/participant"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/productscience/inference/x/inference/types"
)

/*
enum HardwareNodeStatus {
UNKNOWN = 0;
INFERENCE = 1;
POC = 2;
TRAINING = 3;
}
*/

// BrokerChainBridge defines the interface for the broker to interact with the blockchain.
// This abstraction allows for easier testing and isolates the broker from the specifics
// of the cosmos client implementation.
type BrokerChainBridge interface {
	GetHardwareNodes() (*types.QueryHardwareNodesResponse, error)
	SubmitHardwareDiff(diff *types.MsgSubmitHardwareDiff) error
	GetBlockHash(height int64) (string, error)
	GetGovernanceModels() (*types.QueryModelsAllResponse, error)
	GetCurrentEpochGroupData() (*types.QueryCurrentEpochGroupDataResponse, error)
	GetEpochGroupDataByModelId(pocHeight uint64, modelId string) (*types.QueryGetEpochGroupDataResponse, error)
	GetPreservedNodesSnapshot() (*types.QueryPreservedNodesSnapshotResponse, error)
	GetParams() (*types.QueryParamsResponse, error)
	GetPocStageRecipe(stageHeight int64) (*types.QueryPocStageRecipeResponse, error)
	GetEpochPocRecipe(epochIndex uint64) (*types.QueryPocStageRecipeResponse, error)
}

type BrokerChainBridgeImpl struct {
	client       cosmosclient.CosmosMessageClient
	chainNodeUrl string
}

func NewBrokerChainBridgeImpl(client cosmosclient.CosmosMessageClient, chainNodeUrl string) BrokerChainBridge {
	return &BrokerChainBridgeImpl{client: client, chainNodeUrl: chainNodeUrl}
}

func (b *BrokerChainBridgeImpl) GetHardwareNodes() (*types.QueryHardwareNodesResponse, error) {
	queryClient := b.client.NewInferenceQueryClient()
	req := &types.QueryHardwareNodesRequest{
		Participant: b.client.GetAccountAddress(),
	}
	resp, err := queryClient.HardwareNodes(b.client.GetContext(), req)
	if err == nil && resp != nil && resp.Nodes != nil {
		if setter, ok := b.client.(interface {
			SetHardwarePrev([]*types.HardwareNode)
		}); ok {
			setter.SetHardwarePrev(resp.Nodes.HardwareNodes)
		}
	}
	return resp, err
}

func (b *BrokerChainBridgeImpl) SubmitHardwareDiff(diff *types.MsgSubmitHardwareDiff) error {
	_, err := b.client.SendTransactionAsyncWithRetry(diff)
	return err
}

func (b *BrokerChainBridgeImpl) GetBlockHash(height int64) (string, error) {
	client, err := cosmosclient.NewRpcClient(b.chainNodeUrl)
	if err != nil {
		return "", err
	}

	// Header, not Block: the hash comes from the header alone, and /block makes
	// the node load and send every transaction in it.
	res, err := client.Header(context.Background(), &height)
	if err != nil {
		return "", err
	}

	return res.Header.Hash().String(), nil
}

func (b *BrokerChainBridgeImpl) GetGovernanceModels() (*types.QueryModelsAllResponse, error) {
	queryClient := b.client.NewInferenceQueryClient()
	req := &types.QueryModelsAllRequest{}
	return queryClient.ModelsAll(b.client.GetContext(), req)
}

func (b *BrokerChainBridgeImpl) GetCurrentEpochGroupData() (*types.QueryCurrentEpochGroupDataResponse, error) {
	queryClient := b.client.NewInferenceQueryClient()
	req := &types.QueryCurrentEpochGroupDataRequest{}
	return queryClient.CurrentEpochGroupData(b.client.GetContext(), req)
}

func (b *BrokerChainBridgeImpl) GetEpochGroupDataByModelId(epochIndex uint64, modelId string) (*types.QueryGetEpochGroupDataResponse, error) {
	queryClient := b.client.NewInferenceQueryClient()
	req := &types.QueryGetEpochGroupDataRequest{
		EpochIndex: epochIndex,
		ModelId:    modelId,
	}
	return queryClient.EpochGroupData(b.client.GetContext(), req)
}

func (b *BrokerChainBridgeImpl) GetPreservedNodesSnapshot() (*types.QueryPreservedNodesSnapshotResponse, error) {
	queryClient := b.client.NewInferenceQueryClient()
	return queryClient.PreservedNodesSnapshot(b.client.GetContext(), &types.QueryPreservedNodesSnapshotRequest{})
}

func (b *BrokerChainBridgeImpl) GetParams() (*types.QueryParamsResponse, error) {
	queryClient := b.client.NewInferenceQueryClient()
	return queryClient.Params(b.client.GetContext(), &types.QueryParamsRequest{})
}

func (b *BrokerChainBridgeImpl) GetPocStageRecipe(stageHeight int64) (*types.QueryPocStageRecipeResponse, error) {
	queryClient := b.client.NewInferenceQueryClient()
	return queryClient.PocStageRecipe(b.client.GetContext(), &types.QueryPocStageRecipeRequest{Lookup: &types.QueryPocStageRecipeRequest_StageHeight{StageHeight: stageHeight}})
}

func (b *BrokerChainBridgeImpl) GetEpochPocRecipe(epochIndex uint64) (*types.QueryPocStageRecipeResponse, error) {
	return b.client.NewInferenceQueryClient().PocStageRecipe(b.client.GetContext(), &types.QueryPocStageRecipeRequest{Lookup: &types.QueryPocStageRecipeRequest_EpochIndex{EpochIndex: epochIndex}})
}

type Broker struct {
	highPriorityCommands  chan Command
	lowPriorityCommands   chan Command
	nodes                 map[string]*NodeWithState
	mu                    sync.RWMutex
	curMaxNodesNum        atomic.Uint64
	pocNodeNumbersMu      sync.Mutex
	pocNodeNumbers        *pocNodeNumbers
	nextRegistrationSeq   atomic.Uint64
	chainBridge           BrokerChainBridge
	link                  nodeLink
	transports            *mlnodeapi.Transports
	phaseTracker          *chainphase.ChainPhaseTracker
	participantInfo       participant.CurrenParticipantInfo
	callbackUrl           string
	reconcileTrigger      chan struct{}
	lastEpochIndex        uint64
	lastEpochPhase        types.EpochPhase
	persistedFingerprints sync.Map
	lastDeployments       map[string]mlnodelink.Deployment
	configManager         *apiconfig.ConfigManager
	lockMap               map[string]lockEntry
	lockMapMu             sync.Mutex
	staleApplied          map[string]struct{}
	ownEpochModels        map[string]bool
}

type lockEntry struct {
	nodeID          string
	registrationSeq uint64
	createdAt       time.Time
}

// GetParticipantAddress returns the current participant's address if available.
func (b *Broker) GetParticipantAddress() string {
	if b == nil || b.participantInfo == nil {
		return ""
	}
	return b.participantInfo.GetAddress()
}

func hexEncodeSeed(seed []byte) string {
	if len(seed) == 0 {
		return ""
	}
	return hex.EncodeToString(seed)
}

type ModelArgs struct {
	Args          []string                 `json:"args"`
	ModelOverride *apiconfig.ModelOverride `json:"model_override,omitempty"`
}

type Node struct {
	Host             string               `json:"host"`
	InferenceSegment string               `json:"inference_segment"`
	InferencePort    int                  `json:"inference_port"`
	PoCSegment       string               `json:"poc_segment"`
	PoCPort          int                  `json:"poc_port"`
	Models           map[string]ModelArgs `json:"models"`
	Id               string               `json:"id"`
	MaxConcurrent    int                  `json:"max_concurrent"`
	NodeNum          uint64               `json:"node_num"`
	Hardware         []apiconfig.Hardware `json:"hardware"`
	RegistrationSeq  uint64               `json:"registration_seq,omitempty"`
}

func (n *Node) InferenceUrl() string {
	return fmt.Sprintf("http://%s:%d%s", n.Host, n.InferencePort, n.InferenceSegment)
}

func (n *Node) InferenceUrlWithVersion(version string) string {
	if version == "" {
		return n.InferenceUrl()
	}
	return fmt.Sprintf("http://%s:%d/%s%s", n.Host, n.InferencePort, version, n.InferenceSegment)
}

func (n *Node) PoCUrl() string {
	return fmt.Sprintf("http://%s:%d%s", n.Host, n.PoCPort, n.PoCSegment)
}

func (n *Node) PoCUrlWithVersion(version string) string {
	if version == "" {
		return n.PoCUrl()
	}
	return fmt.Sprintf("http://%s:%d/%s%s", n.Host, n.PoCPort, version, n.PoCSegment)
}

type NodeWithState struct {
	Node  Node
	State NodeState
}

// AdminState tracks administrative enable/disable status
type AdminState struct {
	Enabled bool   `json:"enabled"`
	Epoch   uint64 `json:"epoch"`
}

type NodeState struct {
	IntendedStatus    types.HardwareNodeStatus `json:"intended_status"`
	PocIntendedStatus PocStatus                `json:"poc_intended_status"`

	// Link is the ML node link's status of the node; it is set on the copies GetNodes returns.
	Link *mlnodelink.Status `json:"-"`

	LockCount     int    `json:"lock_count"`
	FailureReason string `json:"failure_reason"`
	// StatusTimestamp is the link's HealthSince; GetNodes sets it on the copies it returns.
	StatusTimestamp time.Time  `json:"status_timestamp"`
	AdminState      AdminState `json:"admin_state"`
	// RegistrationSeq is assigned once at RegisterNode. It does not
	// reset across reconciles; re-registering the same id gets a new value.
	RegistrationSeq uint64 `json:"registration_seq,omitempty"`

	// Epoch data for this node, keyed by model_id.
	// We currently expect one item in each map.
	// EpochMLNodes stores this node's own MLNodeInfo, not all epoch ML nodes.
	EpochModels     map[string]types.Model      `json:"epoch_models"`
	EpochMLNodes    map[string]types.MLNodeInfo `json:"epoch_ml_nodes"`
	PreservedModels map[string]bool             `json:"preserved_models"`
}

// MarshalJSON derives current_status, poc_current_status, ml_node_version and poc_validation_inference from the link status.
func (s NodeState) MarshalJSON() ([]byte, error) {
	type Alias NodeState
	view := linkView(s.Link)
	return json.Marshal(&struct {
		IntendedStatus         string    `json:"intended_status"`
		CurrentStatus          string    `json:"current_status"`
		PocCurrentStatus       PocStatus `json:"poc_current_status"`
		MlNodeVersion          string    `json:"ml_node_version"`
		PoCValidationInference bool      `json:"poc_validation_inference"`
		Alias
	}{
		IntendedStatus:         s.IntendedStatus.String(),
		CurrentStatus:          view.hardware.String(),
		PocCurrentStatus:       view.poc,
		MlNodeVersion:          view.version,
		PoCValidationInference: view.validationInference,
		Alias:                  (Alias)(s),
	})
}

// ShouldBeOperational checks if node should be operational based on admin state and current epoch
func (s *NodeState) ShouldBeOperational(latestEpoch uint64, currentPhase types.EpochPhase) bool {
	return ShouldBeOperational(s.AdminState, latestEpoch, currentPhase)
}

// ShouldContinueInference reports whether this node is in the active preserved
// snapshot for any of its models and should keep serving inference.
func (s *NodeState) ShouldContinueInference() bool {
	return len(s.PreservedModels) > 0
}

func ShouldBeOperational(adminState AdminState, latestEpoch uint64, currentPhase types.EpochPhase) bool {
	if adminState.Enabled {
		if latestEpoch > adminState.Epoch {
			return true
		} else { // latestEpoch == adminState.Epoch
			return currentPhase == types.InferencePhase
		}
	} else {
		return adminState.Epoch >= latestEpoch
	}
}

type NodeResponse struct {
	Node  Node      `json:"node"`
	State NodeState `json:"state"`
}

func NewBroker(chainBridge BrokerChainBridge, phaseTracker *chainphase.ChainPhaseTracker, participantInfo participant.CurrenParticipantInfo, callbackUrl string, link nodeLink, transports *mlnodeapi.Transports, configManager *apiconfig.ConfigManager) *Broker {
	broker := &Broker{
		highPriorityCommands: make(chan Command, 100),
		lowPriorityCommands:  make(chan Command, 10000),
		nodes:                make(map[string]*NodeWithState),
		chainBridge:          chainBridge,
		phaseTracker:         phaseTracker,
		participantInfo:      participantInfo,
		callbackUrl:          callbackUrl,
		link:                 link,
		transports:           transports,
		reconcileTrigger:     make(chan struct{}, 1),
		lastDeployments:      make(map[string]mlnodelink.Deployment),
		configManager:        configManager,
		lockMap:              make(map[string]lockEntry),
	}

	go broker.processCommands()
	go nodeSyncWorker(broker)
	go broker.reconcilerLoop()
	return broker
}

func (b *Broker) GetChainBridge() BrokerChainBridge {
	return b.chainBridge
}

func (b *Broker) GetPhaseTracker() *chainphase.ChainPhaseTracker {
	return b.phaseTracker
}

func (b *Broker) EpochRecipe(epochIndex uint64) (*types.PocStageRecipe, error) {
	if b.chainBridge == nil {
		return nil, fmt.Errorf("missing PoC recipe for epoch %d", epochIndex)
	}
	resp, err := b.chainBridge.GetEpochPocRecipe(epochIndex)
	if err != nil {
		return nil, err
	}
	if resp == nil || !resp.Found || resp.Recipe == nil {
		return nil, fmt.Errorf("missing PoC recipe for epoch %d", epochIndex)
	}
	return resp.Recipe, nil
}

func (b *Broker) StageRecipe(stageHeight int64) (*types.PocStageRecipe, error) {
	var event *types.ConfirmationPoCEvent
	if b.phaseTracker != nil {
		if st := b.phaseTracker.GetCurrentEpochState(); st != nil {
			event = st.ActiveConfirmationPoCEvent
		}
	}
	if event != nil && event.Recipe != nil && event.TriggerHeight == stageHeight {
		return event.Recipe, nil
	}
	if b.chainBridge == nil {
		return nil, fmt.Errorf("missing PocStageRecipe for height %d", stageHeight)
	}
	resp, err := b.chainBridge.GetPocStageRecipe(stageHeight)
	if err != nil {
		return nil, err
	}
	if resp == nil || !resp.Found || resp.Recipe == nil {
		return nil, fmt.Errorf("missing PocStageRecipe for height %d", stageHeight)
	}
	return resp.Recipe, nil
}

func (b *Broker) LoadNodeToBroker(node *apiconfig.InferenceNodeConfig) chan NodeCommandResponse {
	if node == nil {
		return nil
	}

	cmd := NewRegisterNodeCommand(*node)
	err := b.QueueMessage(cmd)
	if err != nil {
		logging.Error("Error loading node to broker", types.Nodes, "error", err)
		panic(err)
		// return nil
	}
	return cmd.Response
}

func nodeSyncWorker(broker *Broker) {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		logging.Debug("Syncing nodes", types.Nodes)
		if err := broker.QueueMessage(NewSyncNodesCommand()); err != nil {
			logging.Error("Error syncing nodes", types.Nodes, "error", err)
		}
	}
}

func (b *Broker) processCommands() {
	for {
		select {
		case command := <-b.highPriorityCommands:
			b.executeCommand(command)
		default:
			select {
			case command := <-b.highPriorityCommands:
				b.executeCommand(command)
			case command := <-b.lowPriorityCommands:
				b.executeCommand(command)
			}
		}
	}
}

func (b *Broker) executeCommand(command Command) {
	logging.Debug("Processing command", types.Nodes, "type", reflect.TypeOf(command).String())
	switch command := command.(type) {
	case LockAvailableNode:
		b.lockAvailableNode(command)
	case ReleaseNode:
		b.releaseNode(command)
	case RegisterNode:
		command.Execute(b)
	case RemoveNode:
		command.Execute(b)
	case UpdateNode:
		command.Execute(b)
	case GetNodesCommand:
		command.Execute(b)
	case SyncNodesCommand:
		b.syncNodes()
	case SetNodeAdminStateCommand:
		command.Execute(b)
	case UpdateNodeHardwareCommand:
		command.Execute(b)
	case InferenceUpAllCommand:
		command.Execute(b)
	case StartPocCommand:
		command.Execute(b)
	case InitValidateCommand:
		command.Execute(b)
	default:
		logging.Error("Unregistered command type", types.Nodes, "type", reflect.TypeOf(command).String())
	}
}

type InvalidCommandError struct {
	Message string
}

func (b *Broker) QueueMessage(command Command) error {
	queue, err := b.commandQueue(command)
	if err != nil {
		return err
	}
	queue <- command
	return nil
}

func (b *Broker) commandQueue(command Command) (chan Command, error) {
	// Check validity of command. Primarily check all `Response` channels to make sure they
	// support buffering, or else we could end up blocking the broker.
	if command.GetResponseChannelCapacity() == 0 {
		logging.Error("Message queued with unbuffered channel", types.Nodes, "command", reflect.TypeOf(command).String())
		return nil, errors.New("response channel must support buffering")
	}

	switch command.(type) {
	case StartPocCommand, InitValidateCommand, InferenceUpAllCommand, SetNodeAdminStateCommand, RegisterNode, RemoveNode, SyncNodesCommand:
		return b.highPriorityCommands, nil
	default:
		return b.lowPriorityCommands, nil
	}
}

// NewNodeClient returns a client for the node at the ML node version in use.
func (b *Broker) NewNodeClient(node *Node) *mlnodeapi.Client {
	return mlnodeapi.New(endpointFor(node, b.configManager.GetCurrentNodeVersion()), b.transports)
}

func (b *Broker) lockAvailableNode(command LockAvailableNode) {
	leastBusyNode := b.getLeastBusyNode(command)

	if leastBusyNode != nil {
		b.mu.Lock()
		leastBusyNode.State.LockCount++
		b.mu.Unlock()
	}
	logging.Debug("Locked node", types.Nodes, "node", leastBusyNode)
	if leastBusyNode == nil {
		command.Response <- nil
	} else {
		command.Response <- nodeWithLease(leastBusyNode)
	}
}

func nodeWithLease(nws *NodeWithState) *Node {
	n := nws.Node
	n.RegistrationSeq = nws.State.RegistrationSeq
	return &n
}

func (b *Broker) getLeastBusyNode(command LockAvailableNode) *NodeWithState {
	epochState := b.phaseTracker.GetCurrentEpochState()
	if epochState.IsNilOrNotSynced() {
		logging.Error("getLeastBusyNode. Cannot get least busy node, epoch state is empty", types.Nodes)
		return nil
	}
	b.mu.RLock()
	defer b.mu.RUnlock()

	// Build skip set
	skip := make(map[string]struct{}, len(command.SkipNodeIDs))
	for _, id := range command.SkipNodeIDs {
		if id != "" {
			skip[id] = struct{}{}
		}
	}

	var leastBusyNode *NodeWithState = nil
	var leastBusyRank mlnodelink.Rank
	for _, node := range b.nodes {
		if _, shouldSkip := skip[node.Node.Id]; shouldSkip {
			logging.Info("Node skipped by LockAvailableNode skip list", types.Nodes, "node_id", node.Node.Id)
			continue
		}
		// TODO: log some kind of a reason as to why the node is not available
		if available, reason, admission := b.nodeAvailable(node, command.Model, epochState.LatestEpoch.EpochIndex, epochState.CurrentPhase); available {
			if leastBusyNode == nil || lessBusy(admission.Rank, node.State.LockCount, leastBusyRank, leastBusyNode.State.LockCount) {
				leastBusyNode, leastBusyRank = node, admission.Rank
			}
		} else {
			logging.Info("Node not available", types.Nodes, "node_id", node.Node.Id, "reason", reason)
		}
	}

	return leastBusyNode
}

type NodeNotAvailableReason = string

// lessBusy orders routable nodes: a lower link rank first, then fewer locks.
func lessBusy(rank mlnodelink.Rank, locks int, otherRank mlnodelink.Rank, otherLocks int) bool {
	if rank != otherRank {
		return rank < otherRank
	}
	return locks < otherLocks
}

// nodeAvailable reports whether the node can take a request; the admission it returns is the one the answer is based on.
func (b *Broker) nodeAvailable(node *NodeWithState, neededModel string, currentEpoch uint64, currentPhase types.EpochPhase) (bool, NodeNotAvailableReason, mlnodelink.Admission) {
	desired, intended := inferenceMode(node.State)
	if !intended {
		return false, fmt.Sprintf("Node is not intended for INFERENCE at the moment: %s", node.State.IntendedStatus), mlnodelink.Admission{}
	}

	admission := b.link.Admission(mlnodelink.NodeID(node.Node.Id), desired)
	if !admission.Routable {
		return false, fmt.Sprintf("Node is not admitted by the link: %s", admission.Reason), admission
	}

	if node.State.LockCount >= admission.MaxConcurrent {
		return false, fmt.Sprintf("Node is locked too many times: lockCount=%d, maxConcurrent=%d", node.State.LockCount, admission.MaxConcurrent), admission
	}

	// Check admin state using provided epoch and phase
	if !node.State.ShouldBeOperational(currentEpoch, currentPhase) {
		return false, fmt.Sprintf("Node is administratively disabled: currentEpoch=%v, currentPhase=%s, adminState = %v", currentEpoch, currentPhase, node.State.AdminState), admission
	}

	if _, found := node.State.EpochModels[neededModel]; !found {
		logging.Info("Node does not have neededModel", types.Nodes, "node_id", node.Node.Id, "neededModel", neededModel)
		return false, fmt.Sprintf("Node does not have model %s", neededModel), admission
	}
	return true, "", admission
}

func (b *Broker) releaseNode(command ReleaseNode) {
	b.mu.Lock()
	node, ok := b.nodes[command.NodeId]
	released := false
	if ok {
		if node.State.RegistrationSeq != command.RegistrationSeq {
			logging.Info("Ignoring release for node. registration seq mismatch", types.Nodes,
				"node_id", command.NodeId,
				"release_registration_seq", command.RegistrationSeq,
				"current_registration_seq", node.State.RegistrationSeq)
		} else if node.State.LockCount <= 0 {
			logging.Info("Ignoring release for node. lock count already 0", types.Nodes,
				"node_id", command.NodeId)
		} else {
			node.State.LockCount--
			released = true
		}
	}
	b.mu.Unlock()

	if !ok {
		command.Response <- false
		return
	}
	if released {
		b.link.ReportOutcome(mlnodelink.NodeID(command.NodeId), mlnodelink.Outcome{At: time.Now(), Kind: command.Outcome.Kind()})
		if !command.Outcome.IsSuccess() {
			logging.Error("Node failed", types.Nodes, "node_id", command.NodeId, "reason", command.Outcome.GetMessage())
		}
		logging.Debug("Released node", types.Nodes, "node_id", command.NodeId)
	}
	command.Response <- released
}

var ErrNoNodesAvailable = errors.New("no nodes available for inference")

func LockNode[T any](
	b *Broker,
	model string,
	action func(node *Node) (T, error),
) (T, error) {
	var zero T

	nodeChan := make(chan *Node, 2)
	err := b.QueueMessage(LockAvailableNode{
		Model:    model,
		Response: nodeChan,
	})
	if err != nil {
		return zero, err
	}
	node := <-nodeChan
	if node == nil {
		return zero, ErrNoNodesAvailable
	}

	defer func() {
		queueError := b.QueueMessage(ReleaseNode{
			NodeId:          node.Id,
			RegistrationSeq: node.RegistrationSeq,
			Outcome:         InferenceSuccess{},
			Response:        make(chan bool, 2),
		})

		if queueError != nil {
			logging.Error("Error releasing node", types.Nodes, "error", queueError)
		}
	}()

	return action(node)
}

// FIXME: Should return a copy! To avoid modifying state outside of the broker
func (b *Broker) GetNodes() ([]NodeResponse, error) {
	command := NewGetNodesCommand()
	err := b.QueueMessage(command)
	if err != nil {
		return nil, err
	}
	nodes := <-command.Response

	if nodes == nil {
		return nil, errors.New("Error getting nodes")
	}
	logging.Debug("Got nodes", types.Nodes, "size", len(nodes))
	return nodes, nil
}

func (b *Broker) GetNodeByNodeNum(nodeNum uint64) (*Node, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()

	for _, nodeWithState := range b.nodes {
		if nodeWithState.Node.NodeNum == nodeNum {
			return &nodeWithState.Node, true
		}
	}

	return nil, false
}

func (b *Broker) syncNodes() {
	resp, err := b.chainBridge.GetHardwareNodes()
	if err != nil {
		logging.Error("[sync nodes]. Error getting nodes", types.Nodes, "error", err)
		return
	}
	logging.Info("[sync nodes] Fetched chain nodes", types.Nodes, "size", len(resp.Nodes.HardwareNodes))

	chainNodesMap := make(map[string]*types.HardwareNode)
	for _, node := range resp.Nodes.HardwareNodes {
		chainNodesMap[node.LocalId] = node
	}

	b.mu.RLock()
	nodesCopy := make(map[string]*NodeWithState, len(b.nodes))
	for id, node := range b.nodes {
		nodesCopy[id] = node
	}
	b.mu.RUnlock()

	logging.Info("[sync nodes] Local nodes", types.Nodes, "size", len(nodesCopy))

	diff := b.calculateNodesDiff(chainNodesMap, nodesCopy)

	logging.Info("[sync nodes] Hardware diff computed", types.Nodes, "diff", diff)

	if len(diff.Removed) == 0 && len(diff.NewOrModified) == 0 {
		logging.Info("[sync nodes] No diff to submit", types.Nodes)
	} else {
		logging.Info("[sync nodes] Submitting diff", types.Nodes)
		if err = b.chainBridge.SubmitHardwareDiff(&diff); err != nil {
			logging.Error("[sync nodes] Error submitting diff", types.Nodes, "error", err)
		}
	}
}

func (b *Broker) calculateNodesDiff(chainNodesMap map[string]*types.HardwareNode, localNodes map[string]*NodeWithState) types.MsgSubmitHardwareDiff {
	var diff types.MsgSubmitHardwareDiff
	diff.Creator = b.participantInfo.GetAddress()

	for id, localNode := range localNodes {
		status, _ := b.link.Status(mlnodelink.NodeID(id))
		localHWNode := convertInferenceNodeToHardwareNode(localNode, b.supportedNodeModels(localNode.Node.Models), status)

		chainNode, exists := chainNodesMap[id]
		if !exists {
			diff.NewOrModified = append(diff.NewOrModified, localHWNode)
		} else if !areHardwareNodesEqual(localHWNode, chainNode) {
			diff.NewOrModified = append(diff.NewOrModified, localHWNode)
		}
	}

	for id, chainNode := range chainNodesMap {
		if _, exists := localNodes[id]; !exists {
			diff.Removed = append(diff.Removed, chainNode)
		}
	}
	return diff
}

// convertInferenceNodeToHardwareNode converts a local InferenceNode into a HardwareNode.
func convertInferenceNodeToHardwareNode(in *NodeWithState, nodeModels map[string]ModelArgs, status mlnodelink.Status) *types.HardwareNode {
	node := in.Node
	hardware := make([]*types.Hardware, 0, len(node.Hardware))
	for _, hw := range node.Hardware {
		hardware = append(hardware, &types.Hardware{
			Type:  hw.Type,
			Count: hw.Count,
		})
	}

	modelNames := make([]string, 0)
	for model := range nodeModels {
		modelNames = append(modelNames, model)
	}

	// sort models names to make sure they will be in same order every time
	sort.Strings(modelNames)

	return &types.HardwareNode{
		LocalId:  node.Id,
		Status:   status.HardwareStatus(),
		Hardware: hardware,
		Models:   modelNames,
		Host:     node.Host,
		Port:     strconv.Itoa(node.PoCPort),
		Version:  status.Version,
	}
}

// areHardwareNodesEqual performs a field-by-field comparison between two HardwareNodes.
func areHardwareNodesEqual(a, b *types.HardwareNode) bool {
	// Compare each field that determines whether the node has changed.
	if a.LocalId != b.LocalId {
		return false
	}
	if a.Status != b.Status {
		return false
	}
	if len(a.Hardware) != len(b.Hardware) {
		return false
	}

	if !hardwareEquals(a, b) {
		return false
	}

	if a.Version != b.Version {
		return false
	}
	if a.Host != b.Host {
		return false
	}
	if a.Port != b.Port {
		return false
	}

	return true
}

func hardwareEquals(a *types.HardwareNode, b *types.HardwareNode) bool {
	if len(a.Models) != len(b.Models) {
		return false
	}

	aModels := make([]string, len(a.Models))
	bModels := make([]string, len(b.Models))
	copy(aModels, a.Models)
	copy(bModels, b.Models)
	sort.Strings(aModels)
	sort.Strings(bModels)

	for i := range aModels {
		if aModels[i] != bModels[i] {
			return false
		}
	}

	aHardware := make([]*types.Hardware, len(a.Hardware))
	bHardware := make([]*types.Hardware, len(b.Hardware))
	copy(aHardware, a.Hardware)
	copy(bHardware, b.Hardware)

	sort.Slice(aHardware, func(i, j int) bool {
		if aHardware[i].Type == aHardware[j].Type {
			return aHardware[i].Count < aHardware[j].Count
		}
		return aHardware[i].Type < aHardware[j].Type
	})
	sort.Slice(bHardware, func(i, j int) bool {
		if bHardware[i].Type == bHardware[j].Type {
			return bHardware[i].Count < bHardware[j].Count
		}
		return bHardware[i].Type < bHardware[j].Type
	})

	for i := range aHardware {
		if aHardware[i].Type != bHardware[i].Type || aHardware[i].Count != bHardware[i].Count {
			return false
		}
	}

	return true
}

type pocParams struct {
	startPoCBlockHeight int64
	startPoCBlockHash   string
	models              map[string]apiconfig.PoCModelConfigCache
	pocStrongerRng      bool
	scheme              types.PocScheme
	epochModelsOnly     bool
}

const reconciliationInterval = 30 * time.Second

func (b *Broker) TriggerReconciliation() {
	select {
	case b.reconcileTrigger <- struct{}{}:
	default:
	}
}

func (b *Broker) reconcilerLoop() {
	ticker := time.NewTicker(reconciliationInterval)
	defer ticker.Stop()

	for {
		select {
		case <-b.reconcileTrigger:
			b.reconcileIfSynced("Reconciliation triggered manually")
		case <-ticker.C:
			b.reconcileIfSynced("Reconciliation triggered by timer")
			b.reconcileOnVersionChange()
			b.evictExpiredLocks()
		}
	}
}

type VersionHealthReport struct {
	IsAlive bool   `json:"is_alive"`
	Error   string `json:"error,omitempty"`
}

// reconcileOnVersionChange restates every node to the link when the ML node version changes.
func (b *Broker) reconcileOnVersionChange() {
	if b.configManager.ShouldRefreshClients() {
		currentVersion := b.configManager.GetCurrentNodeVersion()
		lastUsedVersion := b.configManager.GetLastUsedVersion()

		logging.Info("MLNode version change detected - restating all nodes to the link", types.Nodes,
			"oldVersion", lastUsedVersion, "newVersion", currentVersion)

		// The next reconciliation upserts every node with the endpoints of the new version.
		b.TriggerReconciliation()

		// Update last used version (fire and forget - if this fails, we'll retry next cycle)
		if err := b.configManager.SetLastUsedVersion(currentVersion); err != nil {
			logging.Warn("Failed to update last used version", types.Config, "error", err)
		}
	} else {
		// Ensure lastUsedVersion is set if it's empty (first time initialization)
		if b.configManager.GetLastUsedVersion() == "" {
			currentVersion := b.configManager.GetCurrentNodeVersion()
			if currentVersion != "" {
				if err := b.configManager.SetLastUsedVersion(currentVersion); err != nil {
					logging.Warn("Failed to initialize last used version", types.Config, "error", err)
				}
			}
		}
	}
	upgradeVersion := b.configManager.GetUpgradePlan().NodeVersion
	if upgradeVersion != "" {
		reports := b.CheckVersionHealth(upgradeVersion)
		for nodeId, report := range reports {
			if report.Error != "" {
				logging.Warn("Failed to check MLNode version in upgrade plan", types.Nodes, "node_id", nodeId, "error", report.Error)
			} else if !report.IsAlive {
				logging.Warn("MLNode version in upgrade plan is not alive", types.Nodes, "node_id", nodeId)
			} else {
				logging.Debug("MLNode version in upgrade plan is alive", types.Nodes, "node_id", nodeId)
			}
		}
	}
}

func (b *Broker) reconcileIfSynced(triggerMsg string) {
	epochPhaseInfo := b.phaseTracker.GetCurrentEpochState()
	if epochPhaseInfo.IsNilOrNotSynced() {
		logging.Warn("Reconciliation triggered while epoch phase info is not synced. Skipping", types.Nodes)
		return
	}

	logging.Info(triggerMsg, types.Nodes, "blockHeight", epochPhaseInfo.CurrentBlock.Height)
	b.reconcile(*epochPhaseInfo)
}

func (b *Broker) prefetchPocParams(epochState chainphase.EpochState, nodesToDispatch map[string]*NodeWithState, blockHeight int64) (*pocParams, error) {
	needsPocParams := false
	for _, node := range nodesToDispatch {
		if node.State.IntendedStatus == types.HardwareNodeStatus_POC {
			if node.State.PocIntendedStatus == PocStatusGenerating || node.State.PocIntendedStatus == PocStatusValidating {
				needsPocParams = true
			}
		}
	}

	if needsPocParams {
		if ch := overlayGeneratingChallengeWork(&epochState); ch != nil {
			params := &pocParams{
				startPoCBlockHeight: ch.StartHeight(),
				startPoCBlockHash:   hexEncodeSeed(ch.Seed()),
				epochModelsOnly:     true,
			}
			recipe, err := b.EpochRecipe(ch.Challenge.EpochIndex)
			if err != nil {
				return nil, err
			}
			applyStageRecipe(params, recipe)
			return params, nil
		}

		// CONFIRMATION PoC - use hash from event (populated by chain at generation_start_height)
		if epochState.CurrentPhase == types.InferencePhase && epochState.ActiveConfirmationPoCEvent != nil {
			event := epochState.ActiveConfirmationPoCEvent
			params := &pocParams{
				startPoCBlockHeight: event.TriggerHeight,
				startPoCBlockHash:   event.PocSeedBlockHash,
				epochModelsOnly:     true,
			}
			if err := b.applyFrozenRecipe(params); err != nil {
				logging.Error("Failed to load frozen confirmation PoC recipe", types.PoC, "error", err, "height", event.TriggerHeight)
				return nil, err
			}
			return params, nil
		}

		// REGULAR PoC - query hash as usual
		currentPoCParams, pocParamsErr := b.queryCurrentPoCParams(epochState.LatestEpoch.PocStartBlockHeight)
		if pocParamsErr != nil {
			logging.Error("Failed to query PoC Generation parameters, skipping PoC reconciliation", types.Nodes, "error", pocParamsErr, "blockHeight", blockHeight)
		}
		return currentPoCParams, pocParamsErr
	} else {
		return nil, nil
	}
}

func (b *Broker) resolvePoCModelForNode(
	nodeState *NodeState,
	nodeModels map[string]ModelArgs,
	params *pocParams,
) (apiconfig.PoCModelConfigCache, bool) {
	return resolvePoCModelForNodeWithFilter(nodeState, nodeModels, params, b.pocModelFilter(params))
}

func resolvePoCModelForNodeWithFilter(
	nodeState *NodeState,
	nodeModels map[string]ModelArgs,
	params *pocParams,
	allowed map[string]bool,
) (apiconfig.PoCModelConfigCache, bool) {
	if nodeState == nil || params == nil || len(params.models) == 0 {
		return apiconfig.PoCModelConfigCache{}, false
	}

	if len(nodeState.EpochMLNodes) == 1 {
		for modelID := range nodeState.EpochMLNodes {
			if allowed != nil && !allowed[modelID] {
				return apiconfig.PoCModelConfigCache{}, false
			}
			modelConfig, ok := params.models[modelID]
			if ok {
				return modelConfig, true
			}
		}
		return apiconfig.PoCModelConfigCache{}, false
	}

	if len(nodeState.EpochMLNodes) > 1 {
		return apiconfig.PoCModelConfigCache{}, false
	}
	if params.epochModelsOnly && allowed == nil {
		return apiconfig.PoCModelConfigCache{}, false
	}

	modelIDs := make([]string, 0, len(nodeModels))
	for modelID := range nodeModels {
		modelIDs = append(modelIDs, modelID)
	}
	slices.Sort(modelIDs)
	for _, modelID := range modelIDs {
		if allowed != nil && !allowed[modelID] {
			continue
		}
		modelConfig, ok := params.models[modelID]
		if ok {
			return modelConfig, true
		}
	}
	return apiconfig.PoCModelConfigCache{}, false
}

func (b *Broker) pocModelFilter(params *pocParams) map[string]bool {
	if !params.epochModelsOnly {
		return nil
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.ownEpochModels
}

func filterNodeModelsByPoCParams(nodeModels map[string]ModelArgs, pocParams apiconfig.PoCParamsCache) map[string]ModelArgs {
	if len(nodeModels) == 0 || len(pocParams.Models) == 0 {
		return nodeModels
	}

	filtered := make(map[string]ModelArgs, len(nodeModels))
	for modelID, modelArgs := range nodeModels {
		if _, ok := pocParams.GetModelConfig(modelID); ok {
			filtered[modelID] = modelArgs
		}
	}
	return filtered
}

func (b *Broker) supportedNodeModels(nodeModels map[string]ModelArgs) map[string]ModelArgs {
	if b == nil || b.configManager == nil {
		return nodeModels
	}
	return filterNodeModelsByPoCParams(nodeModels, b.configManager.GetPoCParams())
}

func (b *Broker) resolveSupportedNodeModelID(epochMLNodes map[string]types.MLNodeInfo, nodeModels map[string]ModelArgs) (string, bool) {
	if len(epochMLNodes) == 1 {
		// Chain assignment is authoritative; do not PoC-filter it away.
		return ResolveNodeModelID(epochMLNodes, nodeModels)
	}
	return ResolveNodeModelID(epochMLNodes, b.supportedNodeModels(nodeModels))
}

func ResolveNodeModelID(epochMLNodes map[string]types.MLNodeInfo, nodeModels map[string]ModelArgs) (string, bool) {
	if len(epochMLNodes) == 1 {
		for modelID := range epochMLNodes {
			if _, supported := nodeModels[modelID]; !supported {
				return "", false
			}
			return modelID, true
		}
	}
	if len(epochMLNodes) > 1 {
		return "", false
	}
	// Fresh node, no epoch assignment -- fallback to first model supported by this node.
	// Used by inference deployment and model-check paths.
	modelIDs := make([]string, 0, len(nodeModels))
	for modelID := range nodeModels {
		modelIDs = append(modelIDs, modelID)
	}
	slices.Sort(modelIDs)
	if len(modelIDs) == 0 {
		return "", false
	}
	return modelIDs[0], true
}

func (b *Broker) queryCurrentPoCParams(epochPoCStartHeight int64) (*pocParams, error) {
	hash, err := b.chainBridge.GetBlockHash(epochPoCStartHeight)
	if err != nil {
		logging.Error("Failed to query PoC start block hash", types.Nodes, "height", epochPoCStartHeight, "error", err)
		return nil, err
	}

	params := &pocParams{
		startPoCBlockHeight: epochPoCStartHeight,
		startPoCBlockHash:   hash,
	}
	if err := b.applyFrozenRecipe(params); err != nil {
		return nil, err
	}
	return params, nil
}

func stagePromptAndSteps(model *types.PoCModelConfig, scheme types.PocScheme) (int64, int64) {
	if block, ok := model.SchemeParams(scheme); ok && block != nil {
		if scheme == types.PocScheme_POC_SCHEME_DECODE {
			return block.SeqLen, block.DecodeSteps
		}
		return block.SeqLen, 0
	}
	if scheme == types.PocScheme_POC_SCHEME_DECODE {
		return 0, 0
	}
	return model.SeqLen, 0
}

func applyStageRecipe(params *pocParams, recipe *types.PocStageRecipe) {
	params.scheme = recipe.Scheme
	params.pocStrongerRng = recipe.PocStrongerRngEnabled
	params.models = make(map[string]apiconfig.PoCModelConfigCache, len(recipe.Models))
	for _, modelConfig := range recipe.Models {
		if modelConfig == nil {
			continue
		}
		seqLen, decodeSteps := stagePromptAndSteps(modelConfig, recipe.Scheme)
		params.models[modelConfig.ModelId] = apiconfig.PoCModelConfigCache{
			ModelId:     modelConfig.ModelId,
			SeqLen:      seqLen,
			DecodeSteps: decodeSteps,
		}
	}
}

func (b *Broker) applyFrozenRecipe(params *pocParams) error {
	recipe, err := b.StageRecipe(params.startPoCBlockHeight)
	if err != nil {
		return err
	}
	applyStageRecipe(params, recipe)
	return nil
}

// UpdateNodeWithEpochData queries the current epoch group data from the chain
// and populates the NodeState with the epoch-specific model and MLNode info.
// It only performs the update if the epoch index or phase has changed.
func (b *Broker) UpdateNodeWithEpochData(epochState *chainphase.EpochState) error {
	if epochState.LatestEpoch.EpochIndex <= b.lastEpochIndex && epochState.CurrentPhase == b.lastEpochPhase {
		return nil // No change, no need to update
	}

	logging.Info("Epoch or phase change detected, updating node data with epoch info.", types.Nodes,
		"old_epoch", b.lastEpochIndex, "new_epoch", epochState.LatestEpoch.EpochIndex,
		"old_phase", b.lastEpochPhase, "new_phase", epochState.CurrentPhase)

	// 1. Get the parent epoch group to find all subgroup models
	parentGroupResp, err := b.chainBridge.GetEpochGroupDataByModelId(epochState.LatestEpoch.EpochIndex, "")
	if err != nil {
		logging.Error("Failed to get parent epoch group", types.Nodes, "error", err)
		return err
	}
	if parentGroupResp == nil {
		logging.Error("Parent epoch group data is nil", types.Nodes, "epoch_index", epochState.LatestEpoch.EpochIndex, "epoch_poc_start_block_height", epochState.LatestEpoch.PocStartBlockHeight, "epoch_group_data_poc_start_block_height")
		return nil
	}
	if len(parentGroupResp.EpochGroupData.SubGroupModels) == 0 || parentGroupResp.EpochGroupData.TotalWeight == 0 {
		logging.Warn("Parent epoch group SubGroupModels are empty", types.Nodes, "epoch_index", epochState.LatestEpoch.EpochIndex, "epoch_poc_start_block_height", epochState.LatestEpoch.PocStartBlockHeight, "epoch_group_data_poc_start_block_height", parentGroupResp.EpochGroupData.PocStartBlockHeight)
		return nil
	}

	parentEpochData := parentGroupResp.GetEpochGroupData()

	b.clearNodeEpochData()

	// 2. Track which nodes are found in epoch data
	nodesInEpoch := make(map[string]bool)
	ownModels := make(map[string]bool)
	ownModelsComplete := true

	// 3. Iterate through each model subgroup
	for _, modelId := range parentEpochData.SubGroupModels {
		subgroupResp, err := b.chainBridge.GetEpochGroupDataByModelId(parentEpochData.EpochIndex, modelId)
		if err != nil {
			logging.Error("Failed to get subgroup epoch data", types.Nodes, "model_id", modelId, "error", err)
			ownModelsComplete = false
			continue
		}
		if subgroupResp == nil {
			logging.Warn("Subgroup epoch data response is nil", types.Nodes, "model_id", modelId)
			ownModelsComplete = false
			continue
		}

		subgroup := subgroupResp.EpochGroupData
		if subgroup.ModelSnapshot == nil {
			logging.Error("ModelSnapshot is nil in subgroup", types.Nodes, "model_id", modelId)
			ownModelsComplete = false
			continue
		}

		// 4. Iterate through participants in the subgroup
		for _, weightInfo := range subgroup.ValidationWeights {
			// Check if the participant is the one this broker is managing
			if strings.EqualFold(weightInfo.MemberAddress, b.participantInfo.GetAddress()) {
				ownModels[modelId] = true
				// 5. Iterate through the ML nodes for this participant in the epoch data
				b.UpdateNodeEpochData(weightInfo.MlNodes, modelId, *subgroup.ModelSnapshot)
				// Mark these nodes as found in epoch
				for _, mlNodeInfo := range weightInfo.MlNodes {
					nodesInEpoch[mlNodeInfo.NodeId] = true
				}
			}
		}
	}

	if ownModelsComplete {
		b.mu.Lock()
		b.ownEpochModels = ownModels
		b.mu.Unlock()
	}

	// 6. Populate governance models for nodes not in epoch data (disabled nodes)
	b.mu.RLock()
	nodeIds := make([]string, 0, len(b.nodes))
	for nodeId := range b.nodes {
		if !nodesInEpoch[nodeId] {
			nodeIds = append(nodeIds, nodeId)
		}
	}
	b.mu.RUnlock()

	for _, nodeId := range nodeIds {
		if err := b.populateNodeWithConfiguredModel(nodeId); err != nil {
			logging.Warn("Failed to populate configured model for node not in epoch", types.Nodes, "node_id", nodeId, "error", err)
		}
	}

	if ownModelsComplete {
		b.lastEpochIndex = epochState.LatestEpoch.EpochIndex
		b.lastEpochPhase = epochState.CurrentPhase
	}
	return nil
}

func (b *Broker) clearNodeEpochData() {
	b.mu.Lock()
	defer b.mu.Unlock()

	logging.Info("Clearing node epoch data", types.Nodes)
	b.ownEpochModels = nil
	for _, node := range b.nodes {
		node.State.EpochModels = make(map[string]types.Model)
		node.State.EpochMLNodes = make(map[string]types.MLNodeInfo)
		node.State.PreservedModels = make(map[string]bool)
	}
}

func (b *Broker) clearSingleNodeEpochData(nodeId string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	node, ok := b.nodes[nodeId]
	if !ok {
		return
	}
	node.State.EpochModels = make(map[string]types.Model)
	node.State.EpochMLNodes = make(map[string]types.MLNodeInfo)
	node.State.PreservedModels = make(map[string]bool)
}

func (b *Broker) UpdateNodeEpochData(mlNodes []*types.MLNodeInfo, modelId string, modelSnapshot types.Model) {
	b.mu.Lock()
	defer b.mu.Unlock()

	for _, mlNodeInfo := range mlNodes {
		if node, ok := b.nodes[mlNodeInfo.NodeId]; ok {
			node.State.EpochModels[modelId] = modelSnapshot
			node.State.EpochMLNodes[modelId] = *mlNodeInfo
			logging.Info("Updated epoch data for node", types.Nodes, "node_id", node.Node.Id, "model_id", modelId)
		}
	}
}

func (b *Broker) EnsurePreservedMembershipCached(epochState *chainphase.EpochState) error {
	if epochState == nil || epochState.IsNilOrNotSynced() {
		return nil
	}

	snapshotResp, err := b.chainBridge.GetPreservedNodesSnapshot()
	if err != nil {
		return err
	}

	participantAddr := b.GetParticipantAddress()
	if snapshotResp != nil && snapshotResp.Found && snapshotResp.Snapshot != nil && participantAddr == "" {
		return fmt.Errorf("participant address unavailable for preserved snapshot refresh")
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	for _, node := range b.nodes {
		node.State.PreservedModels = make(map[string]bool)
	}

	if snapshotResp == nil || !snapshotResp.Found || snapshotResp.Snapshot == nil {
		return nil
	}

	for _, modelNodes := range snapshotResp.Snapshot.ModelPreservedNodes {
		for _, p := range modelNodes.Participants {
			if p == nil || p.ParticipantId != participantAddr {
				continue
			}
			for _, nodeID := range p.NodeIds {
				node, ok := b.nodes[nodeID]
				if !ok {
					continue
				}
				if !node.State.ShouldBeOperational(epochState.LatestEpoch.EpochIndex, epochState.CurrentPhase) {
					continue
				}
				node.State.PreservedModels[modelNodes.ModelId] = true
			}
		}
	}
	return nil
}

// PopulateSingleNodeEpochData populates epoch data for a specific node.
// If the node is found in current epoch data, it uses that data.
// Otherwise it falls back to the node's deterministic configured model, but only
// if that model exists in the current epoch subgroup set.
func (b *Broker) PopulateSingleNodeEpochData(nodeId string) error {
	if b.phaseTracker == nil {
		logging.Warn("Cannot populate node epoch data: phase tracker not initialized", types.Nodes, "node_id", nodeId)
		return fmt.Errorf("phase tracker not initialized")
	}
	epochState := b.phaseTracker.GetCurrentEpochState()
	if epochState == nil || epochState.IsNilOrNotSynced() {
		logging.Warn("Cannot populate node epoch data: epoch state not synced", types.Nodes, "node_id", nodeId)
		return fmt.Errorf("epoch state not synced")
	}

	b.clearSingleNodeEpochData(nodeId)

	// Get the parent epoch group to find all subgroup models
	parentGroupResp, err := b.chainBridge.GetEpochGroupDataByModelId(epochState.LatestEpoch.EpochIndex, "")
	if err != nil {
		logging.Error("Failed to get parent epoch group for node", types.Nodes, "node_id", nodeId, "error", err)
		return err
	}
	if parentGroupResp == nil || len(parentGroupResp.EpochGroupData.SubGroupModels) == 0 {
		logging.Warn("Parent epoch group data is empty, leaving node without epoch model assignment", types.Nodes, "node_id", nodeId)
		return nil
	}

	parentEpochData := parentGroupResp.GetEpochGroupData()
	foundInEpoch := false

	// Iterate through each model subgroup to find this node
	for _, modelId := range parentEpochData.SubGroupModels {
		subgroupResp, err := b.chainBridge.GetEpochGroupDataByModelId(parentEpochData.EpochIndex, modelId)
		if err != nil {
			logging.Error("Failed to get subgroup epoch data for node", types.Nodes, "node_id", nodeId, "model_id", modelId, "error", err)
			continue
		}
		if subgroupResp == nil || subgroupResp.EpochGroupData.ModelSnapshot == nil {
			continue
		}

		subgroup := subgroupResp.EpochGroupData

		// Iterate through participants in the subgroup
		for _, weightInfo := range subgroup.ValidationWeights {
			if weightInfo.MemberAddress == b.participantInfo.GetAddress() {
				// Find ML nodes matching this specific node ID
				for _, mlNodeInfo := range weightInfo.MlNodes {
					if mlNodeInfo.NodeId == nodeId {
						b.mu.Lock()
						if node, ok := b.nodes[nodeId]; ok {
							node.State.EpochModels[modelId] = *subgroup.ModelSnapshot
							node.State.EpochMLNodes[modelId] = *mlNodeInfo
							logging.Info("Populated epoch data for node from epoch group", types.Nodes, "node_id", nodeId, "model_id", modelId)
							foundInEpoch = true
						}
						b.mu.Unlock()
					}
				}
			}
		}
	}

	// If node not found in epoch data, populate a deterministic configured model
	if !foundInEpoch {
		logging.Info("Node not found in current epoch data, populating deterministic configured model", types.Nodes, "node_id", nodeId)
		if err := b.populateNodeWithConfiguredModel(nodeId); err != nil {
			return err
		}
	}

	return nil
}

func (b *Broker) populateNodeWithConfiguredModel(nodeId string) error {
	b.mu.RLock()
	node, exists := b.nodes[nodeId]
	if !exists {
		b.mu.RUnlock()
		return fmt.Errorf("node not found: %s", nodeId)
	}
	selectedModelID, ok := b.resolveSupportedNodeModelID(node.State.EpochMLNodes, node.Node.Models)
	b.mu.RUnlock()
	if !ok || selectedModelID == "" {
		return nil
	}

	govModels, err := b.chainBridge.GetGovernanceModels()
	if err != nil {
		logging.Error("Failed to get governance models for node", types.Nodes, "node_id", nodeId, "error", err)
		return err
	}

	var selectedModel *types.Model
	for i := range govModels.Model {
		if govModels.Model[i].Id == selectedModelID {
			selectedModel = &govModels.Model[i]
			break
		}
	}
	if selectedModel == nil {
		logging.Warn("Configured model not found in governance models", types.Nodes, "node_id", nodeId, "model_id", selectedModelID)
		return nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	node, exists = b.nodes[nodeId]
	if !exists {
		return fmt.Errorf("node not found: %s", nodeId)
	}
	node.State.EpochModels[selectedModelID] = *selectedModel
	logging.Info("Populated node with deterministic configured model", types.Nodes, "node_id", nodeId, "model_id", selectedModelID)
	return nil
}

// MergeModelArgs combines model arguments from the epoch snapshot with locally
// configured arguments, with epoch arguments taking precedence.
// It understands arguments as --key or --key value pairs.
func (b *Broker) MergeModelArgs(epochArgs []string, localArgs []string) []string {
	// The final merged arguments, preserving the order from epochArgs, then localArgs.
	mergedArgs := make([]string, 0, len(epochArgs)+len(localArgs))
	// A set to store the keys from epochArgs to check for precedence.
	epochKeys := make(map[string]struct{})

	// 1. Process epochArgs first. They all go into the result and populate epochKeys.
	for i := 0; i < len(epochArgs); i++ {
		arg := epochArgs[i]
		if strings.HasPrefix(arg, "--") {
			key := arg
			epochKeys[key] = struct{}{}
			mergedArgs = append(mergedArgs, key)

			// Check if the next element is a value for this key.
			if i+1 < len(epochArgs) && !strings.HasPrefix(epochArgs[i+1], "--") {
				// It's a value, add it to mergedArgs and skip it in the next iteration.
				mergedArgs = append(mergedArgs, epochArgs[i+1])
				i++
			}
		} else {
			// This case handles a value without a preceding key in epochArgs,
			// which is unlikely but we add it to be safe.
			mergedArgs = append(mergedArgs, arg)
		}
	}

	// 2. Process localArgs and add only the ones with keys not present in epochArgs.
	for i := 0; i < len(localArgs); i++ {
		arg := localArgs[i]
		if strings.HasPrefix(arg, "--") {
			key := arg
			if _, exists := epochKeys[key]; !exists {
				// This key is not in epochArgs, so we can add it.
				mergedArgs = append(mergedArgs, key)

				// Check if it has a value.
				if i+1 < len(localArgs) && !strings.HasPrefix(localArgs[i+1], "--") {
					// It has a value, add it and skip.
					mergedArgs = append(mergedArgs, localArgs[i+1])
					i++
				}
			} else {
				// Key already exists in epoch args, so we skip it.
				// If it has a value, we need to skip that too.
				if i+1 < len(localArgs) && !strings.HasPrefix(localArgs[i+1], "--") {
					i++ // Skip the value of the overridden key.
				}
			}
		}
		// Non-key arguments are ignored here as they are considered values
		// of keys, which are handled within the loop.
	}

	return mergedArgs
}
