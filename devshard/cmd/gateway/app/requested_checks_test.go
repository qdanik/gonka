package app

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"devshard/cmd/gateway/chain"
	"devshard/cmd/gateway/config"
	"devshard/cmd/gateway/limits"
	"devshard/cmd/gateway/metrics"
	"devshard/cmd/gateway/perf"
	"devshard/cmd/gateway/registry"
	"devshard/cmd/gateway/store"
	"devshard/host"
	"devshard/types"
)

// Test flow:
//  1. Compose the gateway without the variable, with it off and with it on.
//  2. Ask for a check of an answer without a key each time.
//  3. Expect the path unknown and no service unless the switch is on, and a refusal for the missing key when it is.
func TestTheSwitchOpensTheRequestedChecks(t *testing.T) {
	for value, wantStatus := range map[string]int{"": http.StatusNotFound, "false": http.StatusNotFound, "true": http.StatusUnauthorized} {
		t.Run("switch "+value, func(t *testing.T) {
			gatewayEnvironment(t)
			t.Setenv("DEVSHARD_ADMIN_API_KEY", routeTestAdminKey)
			if value != "" {
				t.Setenv("GATEWAY_REQUESTED_CHECKS_ENABLED", value)
			}
			composed := composedGateway(t)
			reply := httptest.NewRecorder()
			composed.server.Handler.ServeHTTP(reply, httptest.NewRequest(http.MethodPost, "/v1/admin/devshards/7/checks/40", nil))
			if reply.Code != wantStatus {
				t.Errorf("POST = %d %s, want %d", reply.Code, reply.Body, wantStatus)
			}
			if running := composed.checks.service != nil; running != (value == "true") {
				t.Errorf("service exists: %v with the switch at %q", running, value)
			}
		})
	}
}

type settledSession struct{ weightlessSession }

func (settledSession) SnapshotStateNoInferences() types.EscrowState {
	return types.EscrowState{Phase: types.PhaseSettlement}
}

func (settledSession) Inference(uint64) (types.InferenceRecord, bool) {
	return types.InferenceRecord{Status: types.StatusInvalidated}, true
}

func (settledSession) RequestCheck(context.Context, int, uint64) (host.CheckAnswer, error) {
	return host.CheckAnswerUnavailable, nil
}

func (settledSession) CollectVerdicts(context.Context, map[uint64]struct{}) (map[string]bool, error) {
	return nil, nil
}

// Test flow:
//  1. Store a waiting check of an escrow whose vote ended during finalize, and publish the escrow with the wiring of the gateway.
//  2. Retire the escrow without running a step.
//  3. Expect the check final and invalidated, because the closing escrow got its last look.
func TestARetiringEscrowDecidesItsChecks(t *testing.T) {
	configuration := config.Defaults()
	configuration.RequestedChecks.Enabled = true
	configHolder := config.NewHolder(&configuration)
	gatewayStore, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatalf("store.Open() = %v, want nil", err)
	}
	t.Cleanup(func() { _ = gatewayStore.Close() })
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	waiting := store.RequestedCheck{
		EscrowID: "7", Nonce: 40, State: store.CheckWaiting, HostAnswers: map[string]string{}, Requests: 1,
		RequestedAt: now, Deadline: now.Add(time.Hour), UpdatedAt: now,
	}
	if saved, err := gatewayStore.SaveRequestedCheck(t.Context(), waiting, 0); err != nil || !saved {
		t.Fatalf("SaveRequestedCheck() = %v, %v, want the row saved", saved, err)
	}

	observer, err := chain.NewPhaseObserver(chain.ObserverConfig{PublicAPIBaseURL: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatalf("NewPhaseObserver() = %v, want nil", err)
	}
	answerChecks := &requestedChecks{}
	events := newTestJournal(t)
	escrows, router, _, err := newRouting(routingDeps{
		Sessions: func(context.Context, string) (registry.EscrowSession, error) {
			return settledSession{weightlessSession{participants: []string{"participant-A"}}}, nil
		},
		Capacity:     limits.NewCapacity(func(string, string) bool { return true }),
		Participants: limits.NewParticipantLimiter(limits.ParticipantConfigFromLimits(configuration.Limits), clock),
		Hosts:        perf.NewTracker(configHolder, clock),
		Snapshots:    observer,
		Config:       configHolder,
		Depletion:    &depletionNotice{},
		Finishes:     &finishNotice{},
		Journal:      events,
		Checks:       answerChecks,
		Now:          clock,
	})
	if err != nil {
		t.Fatalf("newRouting() = %v, want a wired router", err)
	}
	t.Cleanup(func() { _ = escrows.Close() })
	t.Cleanup(router.Stop)
	answerChecks.open(&configuration, gatewayStore, escrows, metrics.New(), events, clock)
	if err := escrows.Add(t.Context(), "7", "model-a"); err != nil {
		t.Fatalf("Add() = %v, want nil", err)
	}
	if err := escrows.Retire("7"); err != nil {
		t.Fatalf("Retire() = %v, want nil", err)
	}

	check, _, err := gatewayStore.FindRequestedCheck(t.Context(), "7", 40)
	if err != nil || !check.Final || check.State != store.CheckInvalidated {
		t.Fatalf("check is %q, final %v, error %v, want a final %q", check.State, check.Final, err, store.CheckInvalidated)
	}
}
