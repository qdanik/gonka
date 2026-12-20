package mlnodelink

import (
	"net/http"
	"testing"
	"time"

	"decentralized-api/mlnodelink/mlnodetest"

	"github.com/prometheus/client_golang/prometheus"
)

const pingUpMetric = "dapi_mlnode_ping_up"

// pingUp reads the node's dapi_mlnode_ping_up series from the default registry.
func pingUp(t *testing.T, node string) (float64, bool) {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, family := range families {
		if family.GetName() != pingUpMetric {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "node_id" && label.GetValue() == node {
					return metric.GetGauge().GetValue(), true
				}
			}
		}
	}
	return 0, false
}

// Test flow:
// 1. Run a node whose control plane answers and let one control probe finish.
// 2. Make /state fail and let the next probe finish, then remove the node.
// 3. Assert dapi_mlnode_ping_up of the node is 1, then 0, then gone.
func TestControlProbeResultsMoveThePingMetric(t *testing.T) {
	const node = "ping-metric-node"
	withRig(t, func(r *rig) {
		r.scriptHealthy(node, false)
		r.link.Upsert(specFor(node, 1, ModeInference))
		r.start()

		r.advance(defaultProbeInterval)
		if up, found := pingUp(t, node); !found || up != 1 {
			t.Fatalf("after a good control probe: up %v found %v, want 1 and found", up, found)
		}

		r.script(http.MethodGet, controlURL(node)+"/api/v1/state", mlnodetest.Reply{Status: http.StatusServiceUnavailable})
		r.advance(defaultProbeInterval + time.Second)
		if up, found := pingUp(t, node); !found || up != 0 {
			t.Fatalf("after a failed control probe: up %v found %v, want 0 and found", up, found)
		}

		r.link.Remove(NodeID(node))
		if _, found := pingUp(t, node); found {
			t.Fatalf("the series of a removed node is still published")
		}
	})
}
