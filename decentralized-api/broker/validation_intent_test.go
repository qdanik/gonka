package broker

import (
	"testing"

	"decentralized-api/mlnodelink"

	"github.com/productscience/inference/x/inference/types"
	"github.com/stretchr/testify/require"
)

// Test flow:
// 1. Run InitValidateCommand in a validation phase with one node preserved for inference and one not, once without a challenge and once under challenge.
// 2. Read the mode the link is asked to converge each node to.
// 3. Assert the preserved node keeps serving inference without a challenge and validates under challenge, and the other node validates in both.
func TestInitValidateStatesTheValidationModeToTheLink(t *testing.T) {
	cases := []struct {
		name            string
		underChallenge  bool
		wantPreservedAs mlnodelink.Mode
	}{
		{"preserved node keeps inference", false, mlnodelink.ModeInference},
		{"under challenge nothing is preserved", true, mlnodelink.ModePoCValidate},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			preserved := createTestNode("preserved")
			preserved.State.PreservedModels = map[string]bool{"m": true}
			other := createTestNode("other")
			if tc.underChallenge {
				withOverlay(t, stubChallengeOverlay{self: "me", ch: testOpenCh("me", 500, 900, true, 1)})
			} else {
				withOverlay(t, stubChallengeOverlay{self: "me"})
			}
			b := &Broker{
				nodes:        map[string]*NodeWithState{"preserved": preserved, "other": other},
				phaseTracker: newPhaseTrackerWithPhase(t, types.PoCGenerateWindDownPhase),
			}
			cmd := NewInitValidateCommand()

			cmd.Execute(b)

			require.Equal(t, tc.wantPreservedAs, desiredModeOf(preserved.State))
			require.Equal(t, mlnodelink.ModePoCValidate, desiredModeOf(other.State))
		})
	}
}

// Test flow:
// 1. Ask nodeAvailable for a validating node that the link caps at one request, with none and with one request in flight.
// 2. Compare a validating-rank and a normal-rank candidate with lessBusy at equal load.
// 3. Assert the capped node refuses at its cap, and at equal load the validating node loses to the normal one.
func TestValidatingNodeIsCappedAndRankedBehindNormalNodes(t *testing.T) {
	const admissionCap = 1
	link := newFakeLink()
	link.setAdmission(routingNode, mlnodelink.Admission{Routable: true, MaxConcurrent: admissionCap, Rank: mlnodelink.RankValidating})
	b := &Broker{link: link}

	idle := routingTestNode(types.HardwareNodeStatus_POC, PocStatusValidating, 0)
	atCap := routingTestNode(types.HardwareNodeStatus_POC, PocStatusValidating, admissionCap)
	availableIdle, reasonIdle, _ := b.nodeAvailable(idle, routingModel, routingEpoch, types.PoCValidatePhase)
	availableAtCap, _, _ := b.nodeAvailable(atCap, routingModel, routingEpoch, types.PoCValidatePhase)

	require.True(t, availableIdle, reasonIdle)
	require.False(t, availableAtCap)
	require.True(t, lessBusy(mlnodelink.RankNormal, 3, mlnodelink.RankValidating, 3))
	require.False(t, lessBusy(mlnodelink.RankValidating, 3, mlnodelink.RankNormal, 3))
}
