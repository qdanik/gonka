package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"

	"devshard/cmd/gateway/checks"
	"devshard/cmd/gateway/store"
)

type checkedAnswer struct {
	escrowID string
	nonce    uint64
}

type fakeChecks struct {
	requested []checkedAnswer
	err       error
}

func (f *fakeChecks) Request(_ context.Context, escrowID string, nonce uint64) (store.RequestedCheck, error) {
	f.requested = append(f.requested, checkedAnswer{escrowID, nonce})
	return store.RequestedCheck{EscrowID: escrowID, Nonce: nonce, State: store.CheckWaiting, Executor: "participant-A"}, f.err
}

func (f *fakeChecks) Find(_ context.Context, escrowID string, nonce uint64) (store.RequestedCheck, bool, error) {
	found := slices.Contains(f.requested, checkedAnswer{escrowID, nonce})
	return store.RequestedCheck{EscrowID: escrowID, Nonce: nonce, State: store.CheckValid, Executor: "participant-A"}, found, f.err
}

func bearer(key string) map[string]string { return map[string]string{"Authorization": "Bearer " + key} }

func expectReply(t *testing.T, live *harness, method, target, key string, status int, body string) {
	t.Helper()
	reply := live.request(t, method, target, "", bearer(key))
	if reply.Code != status || (body != "" && reply.Body.String() != body) {
		t.Fatalf("%s %s = %d %s, want %d %s", method, target, reply.Code, reply.Body, status, body)
	}
}

// Test flow:
//  1. Ask without a key, with a wrong one and with a client's.
//  2. Expect a refusal and no check.
func TestACheckNeedsTheAdminKey(t *testing.T) {
	requested := &fakeChecks{}
	live := newHarnessWithChecks(t, requested)
	for _, headers := range []map[string]string{nil, bearer("wrong"), bearer(clientKey)} {
		if reply := live.request(t, http.MethodPost, "/v1/admin/devshards/7/checks/40", "", headers); reply.Code != http.StatusUnauthorized {
			t.Fatalf("POST with %v = %d, want 401", headers, reply.Code)
		}
	}
	if len(requested.requested) != 0 {
		t.Fatalf("requested %+v, want none", requested.requested)
	}
}

// Test flow:
//  1. Read a check nobody requested, then let the operator name an escrow and a nonce and read it back.
//  2. Expect 404 first, then that escrow and nonce requested once, and the escrow and executor in the reply.
//  3. Expect 400 for a nonce that is no number.
func TestOperatorChecksAnyAnswer(t *testing.T) {
	requested := &fakeChecks{}
	live := newHarnessWithChecks(t, requested)
	expectReply(t, live, http.MethodGet, "/v1/admin/devshards/7/checks/41", adminKey, http.StatusNotFound, "")
	expectReply(t, live, http.MethodPost, "/v1/admin/devshards/7/checks/41", adminKey, http.StatusAccepted, "")
	if want := []checkedAnswer{{"7", 41}}; !slices.Equal(requested.requested, want) {
		t.Fatalf("requested %+v, want %+v", requested.requested, want)
	}
	expectReply(t, live, http.MethodGet, "/v1/admin/devshards/7/checks/41", adminKey, http.StatusOK,
		`{"escrow_id":"7","nonce":41,"state":"valid","votes_valid":0,"votes_invalid":0,"vote_threshold":0,"requested_at":"0001-01-01T00:00:00Z","updated_at":"0001-01-01T00:00:00Z","executor":"participant-A","asked_by":"operator","requests":0,"host_answers":null}`+"\n")
	expectReply(t, live, http.MethodPost, "/v1/admin/devshards/7/checks/last", adminKey, http.StatusBadRequest, "")
}

// Test flow:
//  1. Let the service refuse with each of its errors, and let its store fail.
//  2. Expect 404 for a refusal, and 500 with the cause for the store with POST and GET.
func TestCheckFailuresHaveAStatus(t *testing.T) {
	for _, refusal := range []error{checks.ErrUnknownAnswer, checks.ErrUnknownEscrow} {
		live := newHarnessWithChecks(t, &fakeChecks{err: fmt.Errorf("%w: detail", refusal)})
		expectReply(t, live, http.MethodPost, "/v1/admin/devshards/7/checks/40", adminKey, http.StatusNotFound, "")
	}
	live := newHarnessWithChecks(t, &fakeChecks{err: errors.New("disk gone")})
	for _, method := range []string{http.MethodPost, http.MethodGet} {
		expectReply(t, live, method, "/v1/admin/devshards/7/checks/40", adminKey, http.StatusInternalServerError, `{"error":{"message":"disk gone"}}`+"\n")
	}
}

// Test flow:
//  1. Ask for a check by a request's id and by a video's id, as a client and as the operator.
//  2. Expect the reply of an unknown path and no check.
func TestAClientHasNoCheckRoutes(t *testing.T) {
	requested := &fakeChecks{}
	live := newHarnessWithChecks(t, requested)
	for _, key := range []string{clientKey, adminKey} {
		for _, method := range []string{http.MethodPost, http.MethodGet} {
			unknownPath := live.request(t, method, "/v1/no-such-path", "", bearer(key))
			if unknownPath.Code != http.StatusNotFound {
				t.Fatalf("%s of an unknown path = %d, want 404", method, unknownPath.Code)
			}
			expectReply(t, live, method, "/v1/requests/request-1/check", key, unknownPath.Code, unknownPath.Body.String())
			expectReply(t, live, method, "/v1/videos/video-1/check", key, unknownPath.Code, unknownPath.Body.String())
		}
	}
	if len(requested.requested) != 0 {
		t.Fatalf("requested %+v, want none", requested.requested)
	}
}

// Test flow:
//  1. Build the server without the service, which is what the switch does.
//  2. Expect the operator's path to be unknown to it.
func TestSwitchedOffThereIsNoCheckRoute(t *testing.T) {
	live := newHarness(t)
	unknownPath := live.request(t, http.MethodPost, "/v1/no-such-path", "", bearer(adminKey))
	expectReply(t, live, http.MethodPost, "/v1/admin/devshards/7/checks/40", adminKey, unknownPath.Code, unknownPath.Body.String())
}
