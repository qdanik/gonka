package broker

import (
	"strings"
	"testing"

	"decentralized-api/mlnode"

	"github.com/productscience/inference/x/inference/types"
	"github.com/stretchr/testify/require"
)

const (
	routingModel   = "model1"
	routingNode    = "node1"
	routingEpoch   = uint64(5)
	configuredMax  = 10
	admissionLimit = 2
)

func routingTestNode(intended types.HardwareNodeStatus, pocIntended PocStatus, locks int) *NodeWithState {
	return &NodeWithState{
		Node: Node{Id: routingNode, MaxConcurrent: configuredMax},
		State: NodeState{
			IntendedStatus:    intended,
			PocIntendedStatus: pocIntended,
			LockCount:         locks,
			AdminState:        AdminState{Enabled: true, Epoch: 0},
			EpochModels:       map[string]types.Model{routingModel: {}},
		},
	}
}

// Test flow:
// 1. Build nodes with different intents, lock counts and models, and answer the broker's admission question from a fake link.
// 2. Ask nodeAvailable for each.
// 3. Assert availability follows the link's admission and its limit, not the node's configured limit, and the broker's intent and model checks still apply.
func TestNodeAvailableFollowsTheLinkAdmission(t *testing.T) {
	routable := mlnode.Admission{Routable: true, MaxConcurrent: admissionLimit}
	refused := mlnode.Admission{Reason: "health failing"}
	cases := []struct {
		name      string
		node      *NodeWithState
		admission mlnode.Admission
		model     string
		want      bool
		wantText  string
	}{
		{"inference intent and routable", routingTestNode(types.HardwareNodeStatus_INFERENCE, PocStatusIdle, 0), routable, routingModel, true, ""},
		{"capable node validating", routingTestNode(types.HardwareNodeStatus_POC, PocStatusValidating, 0), routable, routingModel, true, ""},
		{"generating PoC does not serve", routingTestNode(types.HardwareNodeStatus_POC, PocStatusGenerating, 0), routable, routingModel, false, "not intended for INFERENCE"},
		{"link refuses a failing node", routingTestNode(types.HardwareNodeStatus_INFERENCE, PocStatusIdle, 0), refused, routingModel, false, "health failing"},
		{"limit comes from the admission", routingTestNode(types.HardwareNodeStatus_INFERENCE, PocStatusIdle, admissionLimit), routable, routingModel, false, "locked too many times"},
		{"below the admission limit", routingTestNode(types.HardwareNodeStatus_INFERENCE, PocStatusIdle, admissionLimit-1), routable, routingModel, true, ""},
		{"model missing", routingTestNode(types.HardwareNodeStatus_INFERENCE, PocStatusIdle, 0), routable, "other-model", false, "does not have model"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			link := newFakeLink()
			link.setAdmission(routingNode, tc.admission)
			b := &Broker{link: link}

			available, reason, _ := b.nodeAvailable(tc.node, tc.model, routingEpoch, types.InferencePhase)

			require.Equal(t, tc.want, available, reason)
			require.True(t, strings.Contains(reason, tc.wantText), "reason %q should mention %q", reason, tc.wantText)
		})
	}
}

// Test flow:
// 1. Take a normal-rank and a Suspect-rank candidate with different lock counts.
// 2. Compare them with lessBusy, also when the Suspect node has fewer locks.
// 3. Assert the normal node is preferred whatever the lock counts, and equal ranks fall back to the lock count.
func TestSuspectNodeIsPreferredLast(t *testing.T) {
	const idleLocks, busyLocks = 0, 5

	require.True(t, lessBusy(mlnode.RankNormal, busyLocks, mlnode.RankSuspect, idleLocks), "the normal node wins although it is busier")
	require.False(t, lessBusy(mlnode.RankSuspect, idleLocks, mlnode.RankNormal, busyLocks))
	require.True(t, lessBusy(mlnode.RankNormal, 1, mlnode.RankNormal, 2), "equal ranks order by lock count")
}

// Test flow:
// 1. Register a node, release its lock with each kind of failure and with success.
// 2. Read what the fake link received.
// 3. Assert every release reaches the link as an outcome of its own kind.
func TestReleaseReportsTheOutcomeKindToTheLink(t *testing.T) {
	kinds := []struct {
		result InferenceResult
		want   mlnode.OutcomeKind
	}{
		{InferenceSuccess{}, mlnode.OutcomeSuccess},
		{InferenceError{Message: "refused", OutcomeKind: mlnode.OutcomeTransportError}, mlnode.OutcomeTransportError},
		{InferenceError{Message: "bad gateway", OutcomeKind: mlnode.OutcomeServerError}, mlnode.OutcomeServerError},
		{InferenceError{Message: "deadline", OutcomeKind: mlnode.OutcomeTimeout}, mlnode.OutcomeTimeout},
		{InferenceError{Message: "bad request", OutcomeKind: mlnode.OutcomeClientError}, mlnode.OutcomeClientError},
		{InferenceError{Message: "unclassified"}, mlnode.OutcomeTransportError},
	}
	for _, tc := range kinds {
		link := newFakeLink()
		b := &Broker{link: link, nodes: map[string]*NodeWithState{routingNode: {Node: Node{Id: routingNode}, State: NodeState{LockCount: 1, RegistrationSeq: 1}}}}

		response := make(chan bool, 1)
		b.releaseNode(ReleaseNode{NodeId: routingNode, RegistrationSeq: 1, Outcome: tc.result, Response: response})

		require.True(t, <-response)
		outcomes := link.outcomesOf(routingNode)
		require.Len(t, outcomes, 1)
		require.Equal(t, tc.want, outcomes[0].Kind, tc.result.GetMessage())
	}
}
