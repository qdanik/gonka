package observability

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	mlnodeValidationOnce        sync.Once
	mlnodeValidationOutstanding *prometheus.GaugeVec
)

func initMLNodeValidationMetrics() {
	mlnodeValidationOnce.Do(func() {
		mlnodeValidationOutstanding = prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "mlnodelink_validation_outstanding",
			Help: "Validation jobs dispatched to an ML node and not yet answered or expired.",
		}, []string{"node_id"})
		prometheus.MustRegister(mlnodeValidationOutstanding)
	})
}

// SetMLNodeValidationOutstanding publishes the number of validation jobs an ML node holds.
func SetMLNodeValidationOutstanding(nodeID string, outstanding int) {
	initMLNodeValidationMetrics()
	mlnodeValidationOutstanding.WithLabelValues(nodeID).Set(float64(outstanding))
}

// DeleteMLNodeValidationOutstanding drops the series of a node that leaves inventory.
func DeleteMLNodeValidationOutstanding(nodeID string) {
	initMLNodeValidationMetrics()
	mlnodeValidationOutstanding.DeleteLabelValues(nodeID)
}
