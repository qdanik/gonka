package mlnodelink

import "testing"

// Test flow:
// 1. Turn each outcome kind into an observation.
// 2. Assert only transport errors and 5xx count as errors, a timeout and a 4xx say nothing and a success is OK.
func TestOutcomeObservationCountsOnlyNodeFaults(t *testing.T) {
	cases := []struct {
		kind       OutcomeKind
		wantOK     bool
		wantCounts bool
	}{
		{OutcomeSuccess, true, false},
		{OutcomeTransportError, false, true},
		{OutcomeServerError, false, true},
		{OutcomeTimeout, false, false},
		{OutcomeClientError, false, false},
	}
	for _, tc := range cases {
		obs := Outcome{At: at(0), Kind: tc.kind}.observation()

		if obs.OK != tc.wantOK || obs.CountsAsError != tc.wantCounts || obs.plane != planeServing || obs.source != sourceTraffic {
			t.Errorf("kind %v: %+v", tc.kind, obs)
		}
	}
}
