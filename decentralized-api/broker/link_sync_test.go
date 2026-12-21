package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"decentralized-api/apiconfig"
	"decentralized-api/chainphase"
	"decentralized-api/mlnode"

	"github.com/productscience/inference/x/inference/types"
	"github.com/stretchr/testify/require"
)

const (
	specModel     = "model-a"
	overrideRepo  = "host/custom-model"
	overrideRev   = "0123456789abcdef0123456789abcdef01234567"
	otherSpecNode = "node-2"
)

func inferenceNode(models map[string]ModelArgs) *NodeWithState {
	node := createTestNode("node-1")
	node.Node.Models = models
	node.State.IntendedStatus = types.HardwareNodeStatus_INFERENCE
	node.State.EpochModels = map[string]types.Model{specModel: {Id: specModel}}
	node.State.EpochMLNodes = map[string]types.MLNodeInfo{specModel: {NodeId: node.Node.Id}}
	return node
}

// Test flow:
// 1. Build the spec of an inference node whose model has a host override of repository and commit.
// 2. Read the deployment the broker states to the link.
// 3. Assert the link loads the override repository and commit and serves them under the governance model id.
func TestSpecForDeploysTheModelOverride(t *testing.T) {
	b := NewTestBroker()
	node := inferenceNode(map[string]ModelArgs{specModel: {ModelOverride: &apiconfig.ModelOverride{HfRepo: overrideRepo, HfCommit: overrideRev}}})

	spec, ok := b.specFor(node, *b.phaseTracker.GetCurrentEpochState(), nil, nil, "")

	require.True(t, ok)
	require.Equal(t, mlnode.ModeInference, spec.Desired.Mode)
	deployment := spec.Desired.Deployment
	require.Equal(t, specModel, deployment.GovernanceID)
	require.Equal(t, overrideRepo, deployment.LoadModel)
	require.Equal(t, overrideRev, deployment.LoadCommit)
	require.Contains(t, deployment.Args, "--served-model-name")
	require.NotEmpty(t, deployment.Fingerprint)
}

// Test flow:
// 1. Build the spec of an inference node, then make the node's model unresolvable.
// 2. Build the spec again, and once more for a node that never had a deployment.
// 3. Assert the node keeps the last deployment, and a node without one is left as it is instead of stated for a deployment.
func TestSpecForKeepsTheLastDeploymentWhenModelResolutionFails(t *testing.T) {
	b := NewTestBroker()
	node := inferenceNode(map[string]ModelArgs{specModel: {}})
	b.mu.Lock()
	b.nodes[node.Node.Id] = node
	b.mu.Unlock()
	epoch := *b.phaseTracker.GetCurrentEpochState()

	first, ok := b.specFor(node, epoch, nil, nil, "")
	require.True(t, ok)
	require.Equal(t, mlnode.ModeInference, first.Desired.Mode)

	node.State.EpochMLNodes = map[string]types.MLNodeInfo{specModel: {NodeId: "node-1"}, "model-b": {NodeId: "node-1"}}
	kept, ok := b.specFor(node, epoch, nil, nil, "")
	require.True(t, ok)
	require.Equal(t, mlnode.ModeInference, kept.Desired.Mode, "a healthy node must survive a failed model resolution")
	require.Equal(t, first.Desired.Deployment, kept.Desired.Deployment)

	fresh := inferenceNode(map[string]ModelArgs{specModel: {}})
	fresh.Node.Id = otherSpecNode
	b.mu.Lock()
	b.nodes[fresh.Node.Id] = fresh
	b.mu.Unlock()
	fresh.State.EpochMLNodes = node.State.EpochMLNodes
	left, ok := b.specFor(fresh, epoch, nil, nil, "")
	require.True(t, ok)
	require.Equal(t, mlnode.ModeUnknown, left.Desired.Mode, "without a deployment to keep the node is left as it is")
}

// Test flow:
// 1. Build the admin JSON of node states with a link status each: serving, PoC generating, failed action and unknown to the link.
// 2. Decode the five derived fields.
// 3. Assert their names and values, which the admin API keeps stable.
func TestNodeStateJSONIsDerivedFromTheLinkStatus(t *testing.T) {
	cases := []struct {
		name       string
		status     *mlnode.Status
		wantStatus string
		wantPoC    PocStatus
		wantVer    string
		wantVal    bool
		wantStream bool
	}{
		{"serving", &mlnode.Status{Health: mlnode.HealthOK, Desired: mlnode.ModeInference, Converged: true, Version: "v3.0.8", ValidationInference: mlnode.CapabilityYes, EventStream: true}, "INFERENCE", PocStatusIdle, "v3.0.8", true, true},
		{"generating", &mlnode.Status{Health: mlnode.HealthOK, Desired: mlnode.ModePoCGenerate, Converged: true}, "POC", PocStatusGenerating, "", false, false},
		{"validating", &mlnode.Status{Health: mlnode.HealthOK, Desired: mlnode.ModePoCValidate, Converged: true}, "POC", PocStatusValidating, "", false, false},
		{"last action failed", &mlnode.Status{Health: mlnode.HealthOK, Desired: mlnode.ModeInference, ActionFailed: true}, "FAILED", PocStatusIdle, "", false, false},
		{"failing", &mlnode.Status{Health: mlnode.HealthFailing, Desired: mlnode.ModeInference}, "FAILED", PocStatusIdle, "", false, false},
		{"unknown to the link", nil, "UNKNOWN", PocStatusIdle, "", false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(NodeState{IntendedStatus: types.HardwareNodeStatus_INFERENCE, Link: tc.status})
			require.NoError(t, err)
			var got struct {
				CurrentStatus          string    `json:"current_status"`
				PocCurrentStatus       PocStatus `json:"poc_current_status"`
				MlNodeVersion          string    `json:"ml_node_version"`
				PoCValidationInference bool      `json:"poc_validation_inference"`
				EventStream            bool      `json:"event_stream"`
			}
			require.NoError(t, json.Unmarshal(raw, &got))
			require.Equal(t, tc.wantStatus, got.CurrentStatus)
			require.Equal(t, tc.wantPoC, got.PocCurrentStatus)
			require.Equal(t, tc.wantVer, got.MlNodeVersion)
			require.Equal(t, tc.wantVal, got.PoCValidationInference)
			require.Equal(t, tc.wantStream, got.EventStream)
		})
	}
}

// Test flow:
// 1. Give the link a node that serves but whose last action failed.
// 2. Compute the hardware diff against an empty chain.
// 3. Assert the chain is told FAILED, as the node reports it.
func TestHardwareDiffReportsFailedWhenTheLastActionFailed(t *testing.T) {
	b := NewTestBroker()
	node := inferenceNode(map[string]ModelArgs{specModel: {}})
	require.NoError(t, b.configManager.SetPoCParams(apiconfig.PoCParamsCache{Models: []apiconfig.PoCModelConfigCache{{ModelId: specModel, SeqLen: 128}}}))
	linkOf(b).setStatus(node.Node.Id, mlnode.Status{Health: mlnode.HealthOK, Desired: mlnode.ModeInference, ActionFailed: true})

	diff := b.calculateNodesDiff(map[string]*types.HardwareNode{}, map[string]*NodeWithState{node.Node.Id: node})

	require.Len(t, diff.NewOrModified, 1)
	require.Equal(t, types.HardwareNodeStatus_FAILED, diff.NewOrModified[0].Status)
}

// Test flow:
// 1. Classify requests that failed: a transport timeout, a refused connection, a 5xx, a 4xx and an application error.
// 2. Read the outcome kind each gets.
// 3. Assert only timeouts, transport failures and 5xx are told apart as health evidence, and a 4xx is a client error.
func TestOutcomeKindOfSeparatesTimeoutsFromOtherFailures(t *testing.T) {
	timeout := &ActionError{Kind: ActionErrorTransport, Err: &url.Error{Op: "Post", URL: "http://node", Err: timeoutErr{}}}
	refused := &ActionError{Kind: ActionErrorTransport, Err: errors.New("connection refused")}
	application := NewApplicationActionError(errors.New("bad input"))

	require.Equal(t, mlnode.OutcomeTimeout, outcomeKindOf(timeout, nil))
	require.Equal(t, mlnode.OutcomeTransportError, outcomeKindOf(refused, nil))
	require.Equal(t, mlnode.OutcomeServerError, outcomeKindOf(nil, &http.Response{StatusCode: http.StatusBadGateway}))
	require.Equal(t, mlnode.OutcomeClientError, outcomeKindOf(nil, &http.Response{StatusCode: http.StatusBadRequest}))
	require.Equal(t, mlnode.OutcomeClientError, outcomeKindOf(application, nil))
	canceled := &ActionError{Kind: ActionErrorTransport, Err: fmt.Errorf("post: %w", context.Canceled)}
	require.Equal(t, mlnode.OutcomeTimeout, outcomeKindOf(canceled, nil), "a cancelled caller says nothing about the node")
}

// Test flow:
// 1. Register a node and let the link hold its first spec.
// 2. Update the node's host and ports only, with the same models.
// 3. Assert the link is stated the new endpoint without waiting for the reconcile timer.
func TestUpdateNodeStatesTheNewEndpointToTheLink(t *testing.T) {
	b := NewTestBroker()
	registerNodeAndSetInferenceStatus(t, b, testRegisterNodeConfig("node1", "old-host", 8080, 5000))
	b.TriggerReconciliation()
	linkOf(b).waitForSpec(t, "node1", "the first spec", func(spec mlnode.Spec) bool { return spec.Endpoint.ControlURL != "" })

	update := NewUpdateNodeCommand(testRegisterNodeConfig("node1", "new-host", 9090, 5050))
	require.NoError(t, b.QueueMessage(update))
	require.NoError(t, (<-update.Response).Error)

	linkOf(b).waitForSpec(t, "node1", "the new endpoint", func(spec mlnode.Spec) bool {
		return strings.Contains(spec.Endpoint.ControlURL, "new-host:5050") && strings.Contains(spec.Endpoint.ServingURL, "new-host:9090")
	})
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

// Test flow:
// 1. A node generates for a challenge during the node-numbering rollout stage, so the numbering source fails.
// 2. Build the spec inside the commit lead of the challenge finish.
// 3. Assert the spec is stated with the wind-down flag, and that it is withheld one block before the commit lead.
func TestSpecForStatesTheWindDownWhenNodeNumberingFails(t *testing.T) {
	const (
		challengeStart   = 500
		challengeFinish  = 900
		inCommitLead     = 897
		beforeCommitLead = 800
	)
	epochParams := &types.EpochParams{EpochLength: 1000, EpochMultiplier: 1, PocStageDuration: 100, PocExchangeDuration: 50, PocValidationDelay: 10, PocValidationDuration: 100}
	withOverlay(t, stubChallengeOverlay{self: "me", ch: testOpenCh("me", challengeStart, challengeFinish, true, 1)})
	params := &pocParams{startPoCBlockHeight: challengeStart, startPoCBlockHash: "abcd", models: map[string]apiconfig.PoCModelConfigCache{specModel: {ModelId: specModel, SeqLen: 128}}}
	specAt := func(height int64) (mlnode.Spec, bool) {
		tracker := &chainphase.ChainPhaseTracker{}
		tracker.Update(chainphase.BlockInfo{Height: height, Hash: "h"}, &types.Epoch{Index: 1, PocStartBlockHeight: 100}, epochParams, true, nil)
		b := NewTestBroker()
		b.phaseTracker = tracker
		b.pocNodeNumbers = &pocNodeNumbers{Height: challengeStart, Models: map[string][]string{specModel: {"n1"}}, Rollout: &pocNodeNumberRollout{Ready: false, LegacyHeight: challengeStart}}
		node := createTestNode("n1")
		node.Node.Models = map[string]ModelArgs{specModel: {}}
		node.State.IntendedStatus = types.HardwareNodeStatus_POC
		node.State.PocIntendedStatus = PocStatusGenerating
		return b.specFor(node, *tracker.GetCurrentEpochState(), params, nil, "")
	}

	spec, stated := specAt(inCommitLead)
	_, statedBeforeLead := specAt(beforeCommitLead)

	require.True(t, stated, "the wind-down must not wait for node numbering")
	require.True(t, spec.Desired.PoC.WindDown)
	require.False(t, statedBeforeLead, "outside the commit lead numbering still gates the start")
}

// Test flow:
// 1. Register two nodes of one model and send a request whose caller cancels it mid-flight.
// 2. Run the retry helper and let the broker handle the release.
// 3. Assert the cancelled request is tried once, not on the second node, and the link hears a timeout outcome.
func TestCancelledRequestIsNotRetriedAndCountsAsTimeout(t *testing.T) {
	const model = "model1"
	b := NewTestBroker()
	for index, id := range []string{"node1", "node2"} {
		registerNodeAndSetInferenceStatus(t, b, apiconfig.InferenceNodeConfig{
			Id: id, Host: "localhost", InferencePort: 8080 + 2*index, InferenceSegment: "/v1", PoCPort: 8081 + 2*index,
			Models: map[string]apiconfig.ModelConfig{model: {}}, MaxConcurrent: 4,
		})
	}
	attemptedNodes := []string{}
	cancelled := &ActionError{Kind: ActionErrorTransport, Err: fmt.Errorf("post: %w", context.Canceled)}

	_, err := DoWithLockedNodeHTTPRetry(b, model, nil, 2, func(node *Node) (*http.Response, *ActionError) {
		attemptedNodes = append(attemptedNodes, node.Id)
		return nil, cancelled
	})
	_, syncErr := b.GetNodes()

	require.Error(t, err)
	require.NoError(t, syncErr)
	require.Len(t, attemptedNodes, 1, "a cancelled request cannot succeed on another node")
	outcomes := linkOf(b).outcomesOf(attemptedNodes[0])
	require.Len(t, outcomes, 1)
	require.Equal(t, mlnode.OutcomeTimeout, outcomes[0].Kind)
}

// Test flow:
// 1. Open a config store with no applied record for a node, then with a record of the same deployment and with a record of another model.
// 2. Read the fingerprint the broker seeds the link with for a node with a model override, and for one without.
// 3. Assert only the override node with no record and the record of another model are seeded to redeploy, and a matching record is seeded as it is.
func TestAppliedFingerprintRedeploysWhatTheRecordCannotConfirm(t *testing.T) {
	const knownFingerprint = "known-fingerprint"
	dir := t.TempDir()
	configPath := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("api:\n  port: 8080\n"), 0o644))
	manager, err := apiconfig.LoadConfigManagerWithPaths(configPath, filepath.Join(dir, "gonka.db"), "")
	require.NoError(t, err)
	b := &Broker{configManager: manager, nodes: map[string]*NodeWithState{}}
	deployment := mlnode.Deployment{GovernanceID: specModel, LoadModel: specModel, Fingerprint: knownFingerprint}
	baseline := inferenceNode(map[string]ModelArgs{specModel: {}})
	override := inferenceNode(map[string]ModelArgs{specModel: {ModelOverride: &apiconfig.ModelOverride{HfRepo: overrideRepo}}})
	ctx := context.Background()

	require.Equal(t, noAppliedFingerprint, b.appliedFingerprint(baseline, deployment), "a baseline node with no record keeps serving")
	require.Equal(t, redeployFingerprint, b.appliedFingerprint(override, deployment), "an override node with no record is redeployed")

	require.NoError(t, manager.SetAppliedDeployment(ctx, baseline.Node.Id, apiconfig.AppliedDeploymentState{ModelID: specModel, Fingerprint: knownFingerprint}))
	require.Equal(t, knownFingerprint, b.appliedFingerprint(baseline, deployment))

	require.NoError(t, manager.SetAppliedDeployment(ctx, baseline.Node.Id, apiconfig.AppliedDeploymentState{ModelID: "other-model", Fingerprint: knownFingerprint}))
	require.Equal(t, redeployFingerprint, b.appliedFingerprint(baseline, deployment), "a record of another model cannot confirm the deployment")
}
