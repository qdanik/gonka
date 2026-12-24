package metrics

import (
	"github.com/prometheus/client_golang/prometheus"

	"devshard/cmd/gateway/store"
)

// RequestedCheckRecorder counts what became of the answers sent to a check. See operations.md, "Requested checks".
type RequestedCheckRecorder struct {
	finished *prometheus.CounterVec
	invalid  *prometheus.CounterVec
}

func NewRequestedCheckRecorder(telemetry *Metrics) *RequestedCheckRecorder {
	recorder := &RequestedCheckRecorder{
		finished: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "devshard_gateway_requested_checks_total",
			Help: "Requested checks that reached a result, by result and by who asked.",
		}, []string{"result", "asked_by"}),
		invalid: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "devshard_gateway_requested_checks_invalid_total",
			Help: "Requested checks in which the asked host found the participant's answer invalid.",
		}, []string{"participant_key"}),
	}
	telemetry.Register(recorder.finished, recorder.invalid)
	return recorder
}

func (r *RequestedCheckRecorder) CheckFinished(result store.CheckState, askedBy string) {
	r.finished.WithLabelValues(metricLabel(string(result), labelUnknown), metricLabel(askedBy, labelUnknown)).Inc()
}

func (r *RequestedCheckRecorder) CheckInvalid(executor string) {
	r.invalid.WithLabelValues(metricLabel(executor, labelUnknown)).Inc()
}
