package broker

import (
	"common/logging"
	"context"
	"errors"
	"sync"
	"time"

	"decentralized-api/apiconfig"
	"decentralized-api/chainphase"
	"decentralized-api/mlnodelink"
	"decentralized-api/mlnodelink/mlnodeapi"

	"github.com/productscience/inference/x/inference/types"
)

// versionHealthTimeout bounds the state read of one node in [Broker.CheckVersionHealth].
const versionHealthTimeout = 2 * time.Second

// nodeLink is what the broker uses of the ML node link: it states what each node should do and reads back what the nodes are doing.
// See decentralized-api/mlnodelink/README.md.
type nodeLink interface {
	Upsert(spec mlnodelink.Spec)
	Remove(node mlnodelink.NodeID)
	Status(node mlnodelink.NodeID) (mlnodelink.Status, bool)
	Admission(node mlnodelink.NodeID, desiredByBroker mlnodelink.Mode) mlnodelink.Admission
	ReportOutcome(node mlnodelink.NodeID, outcome mlnodelink.Outcome)
}

// linkSnapshot is the part of the link status the admin API shows.
type linkSnapshot struct {
	hardware            types.HardwareNodeStatus
	poc                 PocStatus
	version             string
	validationInference bool
}

// linkView derives the admin API fields from the link status; a node the link does not know is UNKNOWN and IDLE.
func linkView(status *mlnodelink.Status) linkSnapshot {
	view := linkSnapshot{hardware: types.HardwareNodeStatus_UNKNOWN, poc: PocStatusIdle}
	if status == nil {
		return view
	}
	view.hardware = status.HardwareStatus()
	view.version = status.Version
	view.validationInference = status.ValidationInference == mlnodelink.CapabilityYes
	if status.Converged {
		switch status.Desired {
		case mlnodelink.ModePoCGenerate:
			view.poc = PocStatusGenerating
		case mlnodelink.ModePoCValidate:
			view.poc = PocStatusValidating
		}
	}
	return view
}

// HardwareStatus is the chain status of the node as the link reports it.
func (s NodeState) HardwareStatus() types.HardwareNodeStatus { return linkView(s.Link).hardware }

// MLNodeVersion is the version the ML node reported to the link.
func (s NodeState) MLNodeVersion() string { return linkView(s.Link).version }

// ValidationInferenceCapable reports whether the ML node recently reported that it serves inference during PoC validation.
func (s NodeState) ValidationInferenceCapable() bool { return linkView(s.Link).validationInference }

// inferenceMode returns the mode the broker wants a node in when it may take inference requests, and whether the intent allows any.
func inferenceMode(state NodeState) (mlnodelink.Mode, bool) {
	switch {
	case state.IntendedStatus == types.HardwareNodeStatus_INFERENCE:
		return mlnodelink.ModeInference, true
	case state.IntendedStatus == types.HardwareNodeStatus_POC && state.PocIntendedStatus == PocStatusValidating:
		return mlnodelink.ModePoCValidate, true
	default:
		return mlnodelink.ModeUnknown, false
	}
}

// desiredModeOf maps the broker's intent to the mode the link converges the node to.
func desiredModeOf(state NodeState) mlnodelink.Mode {
	if mode, ok := inferenceMode(state); ok {
		return mode
	}
	switch {
	case state.IntendedStatus == types.HardwareNodeStatus_STOPPED:
		return mlnodelink.ModeStopped
	case state.IntendedStatus == types.HardwareNodeStatus_POC && state.PocIntendedStatus == PocStatusGenerating:
		return mlnodelink.ModePoCGenerate
	default:
		return mlnodelink.ModeUnknown
	}
}

func endpointFor(node *Node, version string) mlnodeapi.Endpoint {
	return mlnodeapi.Endpoint{ControlURL: node.PoCUrlWithVersion(version), ServingURL: node.InferenceUrlWithVersion(version)}
}

// reconcile states every node's intent to the link; the link converges the ML nodes and keeps their health.
func (b *Broker) reconcile(epochState chainphase.EpochState) {
	blockHeight := epochState.CurrentBlock.Height
	if err := b.preparePoCNodeNumberingRollout(context.Background(), &epochState); err != nil {
		logging.Error("Cannot prepare PoC node numbering rollout", types.PoC, "error", err, "blockHeight", blockHeight)
	}

	b.mu.RLock()
	nodes := make(map[string]*NodeWithState, len(b.nodes))
	for id, node := range b.nodes {
		nodeCopy := *node
		nodes[id] = &nodeCopy
	}
	b.mu.RUnlock()

	params, paramsErr := b.prefetchPocParams(epochState, nodes, blockHeight)
	version := b.configManager.GetCurrentNodeVersion()
	for id, node := range nodes {
		spec, ok := b.specFor(node, epochState, params, paramsErr, version)
		if !ok {
			continue
		}
		b.mu.RLock()
		current, exists := b.nodes[id]
		if exists && current.State.RegistrationSeq == node.State.RegistrationSeq {
			b.link.Upsert(spec)
		}
		b.mu.RUnlock()
		b.persistDeployedFingerprint(id, spec)
	}
}

// specFor builds the link spec of a node from the broker's intent; it returns false when the intent cannot be stated yet, which leaves the link on its previous spec.
// A node whose deployment cannot be resolved and has none to keep is stated with no mode: the link probes it and does not act on it.
func (b *Broker) specFor(node *NodeWithState, epochState chainphase.EpochState, params *pocParams, paramsErr error, version string) (mlnodelink.Spec, bool) {
	id := node.Node.Id
	spec := mlnodelink.Spec{
		Node:          mlnodelink.NodeID(id),
		NodeNum:       node.Node.NodeNum,
		Endpoint:      endpointFor(&node.Node, version),
		MaxConcurrent: node.Node.MaxConcurrent,
		Desired:       mlnodelink.Desired{Mode: desiredModeOf(node.State)},
	}
	switch spec.Desired.Mode {
	case mlnodelink.ModeInference, mlnodelink.ModePoCValidate:
		deployment, err := b.deploymentFor(node)
		if err != nil {
			logging.Warn("Cannot resolve the model deployment; stating no mode for the node", types.Nodes, "node_id", id, "error", err)
			spec.Desired.Mode = mlnodelink.ModeUnknown
			break
		}
		spec.Desired.Deployment = deployment
		if spec.Desired.Mode == mlnodelink.ModePoCValidate {
			spec.Desired.Stage = validationStage(epochState, params)
		}
		if _, known := b.link.Status(spec.Node); !known {
			spec.AppliedFingerprint = b.appliedFingerprint(node, deployment)
		}
	case mlnodelink.ModePoCGenerate:
		start, ok := b.pocStartFor(node, epochState, params, paramsErr)
		if !ok {
			return spec, false
		}
		spec.Desired.PoC = start
		spec.Desired.Stage = start.BlockHeight
	}
	return spec, true
}

func validationStage(epochState chainphase.EpochState, params *pocParams) int64 {
	if params != nil && params.startPoCBlockHeight > 0 {
		return params.startPoCBlockHeight
	}
	return epochState.LatestEpoch.PocStartBlockHeight
}

// deploymentFor resolves what vLLM should run on the node, falling back to the last deployment resolved when the chain cannot be read.
func (b *Broker) deploymentFor(node *NodeWithState) (mlnodelink.Deployment, error) {
	model, err := b.selectInferenceModel(node)
	if err != nil {
		b.mu.RLock()
		last, ok := b.lastDeployments[node.Node.Id]
		b.mu.RUnlock()
		if ok {
			return last, nil
		}
		return mlnodelink.Deployment{}, err
	}
	resolved := b.ResolveModelDeployment(*model, node.Node.Models[model.Id])
	deployment := mlnodelink.Deployment{
		GovernanceID: resolved.GovernanceID,
		LoadModel:    resolved.LoadModel,
		LoadCommit:   resolved.LoadCommit,
		Args:         resolved.Args,
		Fingerprint:  resolved.Fingerprint(),
	}
	b.mu.Lock()
	if b.registeredLocked(node) {
		b.lastDeployments[node.Node.Id] = deployment
	}
	b.mu.Unlock()
	return deployment, nil
}

// errNoEpochModel means the node has no chain-assigned model it supports.
var errNoEpochModel = errors.New("no epoch models available for this node")

func (b *Broker) selectInferenceModel(node *NodeWithState) (*types.Model, error) {
	expectedModelID, ok := b.resolveSupportedNodeModelID(node.State.EpochMLNodes, node.Node.Models)
	if !ok || expectedModelID == "" {
		return nil, errNoEpochModel
	}
	if model, exists := node.State.EpochModels[expectedModelID]; exists {
		return &model, nil
	}
	govModels, err := b.chainBridge.GetGovernanceModels()
	if err != nil {
		return nil, err
	}
	for i := range govModels.Model {
		if govModels.Model[i].Id == expectedModelID {
			return &govModels.Model[i], nil
		}
	}
	return nil, errNoEpochModel
}

const (
	// noAppliedFingerprint seeds a node whose records say nothing about what it runs, so the link keeps it as it is.
	noAppliedFingerprint = ""
	// redeployFingerprint is a fingerprint no deployment has: seeding it makes the link redeploy a node whose records cannot confirm what it runs.
	redeployFingerprint = "redeploy"
)

// appliedFingerprint reads the fingerprint a previous run applied.
// A node with no record is redeployed only when it has a model override, so a baseline node keeps serving; a stale record of a removed node or a record of another model is redeployed too.
func (b *Broker) appliedFingerprint(node *NodeWithState, deployment mlnodelink.Deployment) string {
	nodeID := node.Node.Id
	if b.configManager == nil {
		return noAppliedFingerprint
	}
	if b.hasStaleApplied(nodeID) {
		ctx, cancel := context.WithTimeout(context.Background(), appliedDeploymentDeleteTimeout)
		defer cancel()
		if err := b.configManager.DeleteAppliedDeploymentsForNode(ctx, nodeID); err != nil {
			logging.Warn("Failed to retry applied-deployment delete for stale node", types.Config, "node_id", nodeID, "error", err)
		} else {
			b.clearStaleApplied(nodeID)
		}
		return redeployFingerprint
	}
	applied, found, err := b.configManager.GetAppliedDeployment(context.Background(), nodeID)
	if err != nil {
		logging.Warn("Failed to load applied model deployment", types.Config, "node_id", nodeID, "model_id", deployment.GovernanceID, "error", err)
		return noAppliedFingerprint
	}
	if !found {
		if node.Node.Models[deployment.GovernanceID].ModelOverride != nil {
			return redeployFingerprint
		}
		return noAppliedFingerprint
	}
	if applied.ModelID != deployment.GovernanceID {
		return redeployFingerprint
	}
	b.mu.RLock()
	if b.registeredLocked(node) {
		b.persistedFingerprints.Store(nodeID, applied.Fingerprint)
	}
	b.mu.RUnlock()
	return applied.Fingerprint
}

// registeredLocked reports whether the node a snapshot was taken from is still the registered one; the caller holds b.mu.
func (b *Broker) registeredLocked(node *NodeWithState) bool {
	current, exists := b.nodes[node.Node.Id]
	return exists && current.State.RegistrationSeq == node.State.RegistrationSeq
}

// persistDeployedFingerprint stores the fingerprint the link applied so a restart of dapi can tell whether the deployment changed.
func (b *Broker) persistDeployedFingerprint(nodeID string, spec mlnodelink.Spec) {
	deployment := spec.Desired.Deployment
	if b.configManager == nil || deployment.Fingerprint == noAppliedFingerprint {
		return
	}
	status, ok := b.link.Status(spec.Node)
	if !ok || status.DeployedFingerprint != deployment.Fingerprint {
		return
	}
	if persisted, _ := b.persistedFingerprints.Load(nodeID); persisted == deployment.Fingerprint {
		return
	}
	state := apiconfig.AppliedDeploymentState{ModelID: deployment.GovernanceID, Fingerprint: deployment.Fingerprint}
	if err := b.configManager.SetAppliedDeployment(context.Background(), nodeID, state); err != nil {
		logging.Warn("Failed to persist applied model deployment state", types.Config, "node_id", nodeID, "model_id", deployment.GovernanceID, "error", err)
		return
	}
	b.persistedFingerprints.Store(nodeID, deployment.Fingerprint)
}

// pocStartFor builds the PoC generation parameters of a node; it returns false when the node cannot start PoC yet.
func (b *Broker) pocStartFor(node *NodeWithState, epochState chainphase.EpochState, params *pocParams, paramsErr error) (*mlnodelink.PoCStart, bool) {
	id := node.Node.Id
	if params == nil || params.startPoCBlockHeight <= 0 {
		logging.Error("Cannot start PoC: missing PoC parameters", types.Nodes, "node_id", id, "error", paramsErr)
		return nil, false
	}
	modelConfig, ok := b.resolvePoCModelForNode(&node.State, node.Node.Models, params)
	if !ok {
		logging.Warn("Skipping PoC scheduling without resolvable model", types.PoC, "node_id", id)
		return nil, false
	}
	numbering := pocNumbering{Model: modelConfig.ModelId, TotalNodes: int(b.curMaxNodesNum.Load() + 1)}
	windDown := overlayInCommitLead(&epochState)
	// A wind-down only stops generation, so a failing numbering source must not hold it back.
	if !windDown {
		if err := b.assignPoCNodeNumber(context.Background(), id, params, &numbering); err != nil {
			if errors.Is(err, errPoCNodeNumberRolloutStage) {
				logging.Info("Deferring PoC start during node-numbering rollout stage", types.PoC, "node_id", id, "height", params.startPoCBlockHeight)
			} else {
				logging.Error("Cannot allocate PoC node number", types.PoC, "node_id", id, "error", err)
			}
			return nil, false
		}
	}
	nodeNum := node.Node.NodeNum
	callbackURL := mlnodeapi.PoCCallbackURL(b.callbackUrl, params.scheme, modelConfig.ModelId)
	if numbering.ModelNodeID != nil {
		nodeNum = uint64(*numbering.ModelNodeID)
		callbackURL += "/m"
	}
	return &mlnodelink.PoCStart{
		BlockHeight: params.startPoCBlockHeight,
		BlockHash:   params.startPoCBlockHash,
		PublicKey:   b.participantInfo.GetPubKey(),
		CallbackURL: callbackURL,
		TotalNodes:  numbering.TotalNodes,
		NodeNum:     nodeNum,
		Model:       modelConfig.ModelId,
		SeqLen:      modelConfig.SeqLen,
		DecodeSteps: modelConfig.DecodeSteps,
		Scheme:      params.scheme,
		StrongerRng: params.pocStrongerRng,
		WindDown:    windDown,
	}, true
}

// CheckVersionHealth reads the state of every node at the given ML node version.
func (b *Broker) CheckVersionHealth(version string) map[string]VersionHealthReport {
	b.mu.RLock()
	nodes := make(map[string]Node, len(b.nodes))
	for id, node := range b.nodes {
		nodes[id] = node.Node
	}
	b.mu.RUnlock()

	reports := make(map[string]VersionHealthReport, len(nodes))
	var reportsMutex sync.Mutex
	var group sync.WaitGroup
	for id, node := range nodes {
		group.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), versionHealthTimeout)
			defer cancel()
			_, err := mlnodeapi.New(endpointFor(&node, version), b.transports).State(ctx)
			report := VersionHealthReport{IsAlive: err == nil}
			if err != nil {
				report.Error = err.Error()
			}
			reportsMutex.Lock()
			reports[id] = report
			reportsMutex.Unlock()
		})
	}
	group.Wait()
	return reports
}
