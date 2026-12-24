package app

import (
	"context"
	"time"

	"devshard/cmd/gateway/checks"
	"devshard/cmd/gateway/config"
	"devshard/cmd/gateway/journal"
	"devshard/cmd/gateway/metrics"
	"devshard/cmd/gateway/registry"
	"devshard/cmd/gateway/store"
)

type requestedChecks struct{ service *checks.Service }

type checkedEscrows struct{ escrows *registry.Registry }

func (c checkedEscrows) HoldSession(escrowID string) (checks.Session, func(), bool) {
	held, release, known := c.escrows.HoldSettlement(escrowID)
	if !known {
		return nil, nil, false
	}
	session, checkable := held.(checks.Session)
	if !checkable {
		release()
		return nil, nil, false
	}
	return session, release, true
}

func (r *requestedChecks) open(configuration *config.Config, gatewayStore *store.Store, escrows *registry.Registry, telemetry *metrics.Metrics, events *journal.Journal, now func() time.Time) {
	if !configuration.RequestedChecks.Enabled {
		return
	}
	r.service = checks.New(checks.Deps{
		Store:     gatewayStore,
		Escrows:   checkedEscrows{escrows: escrows},
		Recorder:  metrics.NewRequestedCheckRecorder(telemetry),
		Narrator:  events,
		Retention: time.Duration(configuration.Accounting.RetentionHours) * time.Hour,
		Now:       now,
	})
}

func (r *requestedChecks) start(ctx context.Context) {
	if r != nil && r.service != nil {
		r.service.Start(ctx)
	}
}

func (r *requestedChecks) Stop() {
	if r != nil {
		r.service.Stop()
	}
}

func (r *requestedChecks) escrowRetiring(escrowID string, retiring registry.EscrowSession) {
	if r == nil || r.service == nil {
		return
	}
	if session, checkable := retiring.(checks.Session); checkable {
		r.service.EscrowClosing(escrowID, session)
	}
}
