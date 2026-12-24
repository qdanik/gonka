package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"testing"

	"devshard/cmd/gateway/checks"
	"devshard/cmd/gateway/config"
	"devshard/cmd/gateway/engine"
	"devshard/cmd/gateway/internal/logcapture"
	"devshard/cmd/gateway/internal/logkey"
	"devshard/cmd/gateway/store"
)

const (
	secondClientKey = "other-client-key"
	servedRequest   = "request-1"
	servedNonce     = uint64(40)
)

type fakeChecks struct {
	orders []checks.Order
	err    error
}

func (f *fakeChecks) Request(_ context.Context, order checks.Order) (store.RequestedCheck, error) {
	f.orders = append(f.orders, order)
	return store.RequestedCheck{EscrowID: order.EscrowID, Nonce: order.Nonce, State: store.CheckWaiting, Executor: "participant-A"}, f.err
}

func (f *fakeChecks) Find(_ context.Context, escrowID string, nonce uint64) (store.RequestedCheck, bool, error) {
	found := slices.ContainsFunc(f.orders, func(order checks.Order) bool { return order.EscrowID == escrowID && order.Nonce == nonce })
	return store.RequestedCheck{EscrowID: escrowID, Nonce: nonce, State: store.CheckValid, Executor: "participant-A"}, found, f.err
}

func bearer(key string) map[string]string { return map[string]string{"Authorization": "Bearer " + key} }

func newCheckHarness(t *testing.T, requested RequestedChecks) *harness {
	t.Helper()
	live := newHarnessWithChecks(t, requested, func(configuration *config.Config) {
		configuration.Server.APIKeys = append(configuration.Server.APIKeys, secondClientKey)
	})
	serveChat(t, live, servedNonce)
	return live
}

func serveChat(t *testing.T, live *harness, nonce uint64) {
	t.Helper()
	if served := live.request(t, http.MethodPost, "/v1/chat/completions", chatBody, bearer(clientKey)); served.Code != http.StatusOK {
		t.Fatalf("chat completion = %d %s, want 200", served.Code, served.Body)
	}
	NewRaceLedger(live.accounting).RecordRequest(engine.RaceOutcome{
		RequestID: servedRequest, APIKeyID: live.inference.raced.Load().APIKeyID, EscrowID: "7", Succeeded: true, WinnerNonce: nonce,
	})
}

func expectReply(t *testing.T, live *harness, method, target, key string, status int, body string) {
	t.Helper()
	reply := live.request(t, method, target, "", bearer(key))
	if reply.Code != status || (body != "" && reply.Body.String() != body) {
		t.Fatalf("%s %s = %d %s, want %d %s", method, target, reply.Code, reply.Body, status, body)
	}
}

// Test flow:
//  1. Serve a client one answer and let it send that answer to a check by its request id.
//  2. Expect the order to name the winning attempt and the client.
//  3. Read the check back and expect the verdict without host or escrow details.
func TestClientChecksItsOwnAnswer(t *testing.T) {
	requested := &fakeChecks{}
	live := newCheckHarness(t, requested)
	expectReply(t, live, http.MethodGet, "/v1/requests/request-1/check", clientKey, http.StatusNotFound, "")
	expectReply(t, live, http.MethodPost, "/v1/requests/request-1/check", clientKey, http.StatusAccepted, "")
	want := checks.Order{EscrowID: "7", Nonce: servedNonce, ClientKeyID: live.inference.raced.Load().APIKeyID}
	if len(requested.orders) != 1 || requested.orders[0] != want {
		t.Fatalf("orders %+v, want one %+v", requested.orders, want)
	}
	expectReply(t, live, http.MethodGet, "/v1/requests/request-1/check", clientKey, http.StatusOK,
		`{"request_id":"request-1","state":"valid","votes_valid":0,"votes_invalid":0,"vote_threshold":0,"requested_at":"0001-01-01T00:00:00Z","updated_at":"0001-01-01T00:00:00Z"}`+"\n")
}

// Test flow:
//  1. Serve one client an answer, and store a failed request and one without a served attempt for it.
//  2. Ask for each with POST and GET as the other client or as the owner, and for an id nobody has.
//  3. Expect the same status and body every time, and no order.
func TestAnAnswerThatIsNotTheClientsOwnLooksUnknown(t *testing.T) {
	requested := &fakeChecks{}
	live := newCheckHarness(t, requested)
	own := live.accounting.rows[servedRequest]
	failed, unserved := own, own
	failed.RequestID, failed.Outcome = "failed", store.RequestOutcome("failed")
	unserved.RequestID, unserved.WinnerNonce = "unserved", 0
	live.accounting.Record(failed)
	live.accounting.Record(unserved)
	unknown := live.request(t, http.MethodPost, "/v1/requests/nobody/check", "", bearer(clientKey))
	if unknown.Code != http.StatusNotFound {
		t.Fatalf("unknown request = %d, want 404", unknown.Code)
	}
	for _, method := range []string{http.MethodPost, http.MethodGet} {
		expectReply(t, live, method, "/v1/requests/request-1/check", secondClientKey, http.StatusNotFound, unknown.Body.String())
		expectReply(t, live, method, "/v1/requests/failed/check", clientKey, http.StatusNotFound, unknown.Body.String())
		expectReply(t, live, method, "/v1/requests/unserved/check", clientKey, http.StatusNotFound, unknown.Body.String())
	}
	if len(requested.orders) != 0 {
		t.Fatalf("orders %+v, want none", requested.orders)
	}
}

// Test flow:
//  1. Send a finished video to a check by its id, read the check back, and expect the order to name the video's nonce and its client.
//  2. Ask for another client's video, a failed one, one still being made and an unknown id with POST and GET.
//  3. Expect the reply of an unknown request every time, and no further order.
func TestClientChecksItsOwnVideo(t *testing.T) {
	requested := &fakeChecks{}
	live := newCheckHarness(t, requested)
	owner := idOfAPIKey(clientKey)
	for id, video := range map[string]store.VideoRecord{
		"finished": aVideo("finished", owner, store.VideoCompleted),
		"failed":   aVideo("failed", owner, store.VideoFailed),
		"making":   aVideo("making", owner, store.VideoInProgress),
		"foreign":  aVideo("foreign", idOfAPIKey(secondClientKey), store.VideoCompleted),
	} {
		video.EscrowID, video.Nonce = "7", servedNonce
		live.videos.records[id] = video
	}
	expectReply(t, live, http.MethodPost, "/v1/videos/finished/check", clientKey, http.StatusAccepted, "")
	want := checks.Order{EscrowID: "7", Nonce: servedNonce, ClientKeyID: owner}
	if len(requested.orders) != 1 || requested.orders[0] != want {
		t.Fatalf("orders %+v, want one %+v", requested.orders, want)
	}
	expectReply(t, live, http.MethodGet, "/v1/videos/finished/check", clientKey, http.StatusOK,
		`{"request_id":"finished","state":"valid","votes_valid":0,"votes_invalid":0,"vote_threshold":0,"requested_at":"0001-01-01T00:00:00Z","updated_at":"0001-01-01T00:00:00Z"}`+"\n")

	unknown := live.request(t, http.MethodPost, "/v1/requests/nobody/check", "", bearer(clientKey))
	for _, method := range []string{http.MethodPost, http.MethodGet} {
		for _, id := range []string{"foreign", "failed", "making", "nobody"} {
			expectReply(t, live, method, "/v1/videos/"+id+"/check", clientKey, http.StatusNotFound, unknown.Body.String())
		}
	}
	if len(requested.orders) != 1 {
		t.Fatalf("orders %+v, want no more than the first", requested.orders)
	}
}

// Test flow:
//  1. Ask without a key and with a wrong one, as a client and as an operator.
//  2. Expect a refusal and no order.
func TestACheckNeedsAKey(t *testing.T) {
	requested := &fakeChecks{}
	live := newCheckHarness(t, requested)
	for _, target := range []string{"/v1/requests/request-1/check", "/v1/videos/video-1/check", "/v1/admin/devshards/7/checks/40"} {
		for _, headers := range []map[string]string{nil, bearer("wrong")} {
			if reply := live.request(t, http.MethodPost, target, "", headers); reply.Code != http.StatusUnauthorized && reply.Code != http.StatusForbidden {
				t.Fatalf("POST %s = %d, want a refusal", target, reply.Code)
			}
		}
	}
	expectReply(t, live, http.MethodPost, "/v1/admin/devshards/7/checks/40", clientKey, http.StatusUnauthorized, "")
	if len(requested.orders) != 0 {
		t.Fatalf("orders %+v, want none", requested.orders)
	}
}

// Test flow:
//  1. Let the operator name an escrow and a nonce, then read the check back.
//  2. Expect the order without a client, and the escrow and executor in the reply.
//  3. Expect 400 for a nonce that is no number.
func TestOperatorChecksAnyAnswer(t *testing.T) {
	requested := &fakeChecks{}
	live := newCheckHarness(t, requested)
	expectReply(t, live, http.MethodPost, "/v1/admin/devshards/7/checks/41", adminKey, http.StatusAccepted, "")
	if want := (checks.Order{EscrowID: "7", Nonce: 41}); len(requested.orders) != 1 || requested.orders[0] != want {
		t.Fatalf("orders %+v, want one %+v", requested.orders, want)
	}
	expectReply(t, live, http.MethodGet, "/v1/admin/devshards/7/checks/41", adminKey, http.StatusOK,
		`{"escrow_id":"7","nonce":41,"state":"valid","votes_valid":0,"votes_invalid":0,"vote_threshold":0,"requested_at":"0001-01-01T00:00:00Z","updated_at":"0001-01-01T00:00:00Z","executor":"participant-A","asked_by":"","requests":0,"host_answers":null}`+"\n")
	expectReply(t, live, http.MethodPost, "/v1/admin/devshards/7/checks/last", adminKey, http.StatusBadRequest, "")
}

// Test flow:
//  1. Let the service refuse with each of its errors.
//  2. Expect the status of each at the operator call.
func TestCheckRefusalsHaveAStatus(t *testing.T) {
	for refusal, status := range map[error]int{
		checks.ErrUnknownAnswer:     http.StatusNotFound,
		checks.ErrUnknownEscrow:     http.StatusNotFound,
		checks.ErrClientBudgetSpent: http.StatusTooManyRequests,
	} {
		live := newCheckHarness(t, &fakeChecks{err: fmt.Errorf("%w: detail", refusal)})
		expectReply(t, live, http.MethodPost, "/v1/admin/devshards/7/checks/40", adminKey, status, "")
	}
}

// Test flow:
//  1. Let the records of checks fail and ask with POST and GET, as the client and as the operator.
//  2. Expect 500 with fixed words for the client, and the cause in the log and in the operator's reply.
//  3. Let only the lookup of the client's answer or video fail and expect the same fixed words.
func TestAClientNeverReadsTheCauseOfABrokenStore(t *testing.T) {
	const fixedWords = `{"error":{"message":"the gateway cannot use its records of checks now"}}` + "\n"
	broken := errors.New("disk gone")
	for _, method := range []string{http.MethodPost, http.MethodGet} {
		t.Run(method, func(t *testing.T) {
			logged := logcapture.Install(t)
			requested := &fakeChecks{err: broken}
			live := newCheckHarness(t, requested)
			expectReply(t, live, method, "/v1/requests/request-1/check", clientKey, http.StatusInternalServerError, fixedWords)
			if entry, _ := logged.Find("requested check failed"); logcapture.Field(entry, logkey.Error) != broken || logcapture.Field(entry, logkey.Request) != servedRequest {
				t.Fatalf("logged %+v, want the cause and the request id", entry)
			}
			expectReply(t, live, method, "/v1/admin/devshards/7/checks/40", adminKey, http.StatusInternalServerError, `{"error":{"message":"disk gone"}}`+"\n")

			live.videos.records["video-1"] = aVideo("video-1", idOfAPIKey(clientKey), store.VideoCompleted)
			expectReply(t, live, method, "/v1/videos/video-1/check", clientKey, http.StatusInternalServerError, fixedWords)

			requested.err, live.accounting.findErr, live.videos.findErr = nil, broken, broken
			expectReply(t, live, method, "/v1/requests/request-1/check", clientKey, http.StatusInternalServerError, fixedWords)
			expectReply(t, live, method, "/v1/videos/video-1/check", clientKey, http.StatusInternalServerError, fixedWords)
		})
	}
}

// Test flow:
//  1. Build the server without the service, which is what the switch does.
//  2. Expect every path to be unknown to it.
func TestSwitchedOffThereAreNoCheckRoutes(t *testing.T) {
	live := newCheckHarness(t, nil)
	unknownPath := live.request(t, http.MethodPost, "/v1/no-such-path", "", bearer(clientKey))
	expectReply(t, live, http.MethodPost, "/v1/requests/request-1/check", clientKey, unknownPath.Code, unknownPath.Body.String())
	expectReply(t, live, http.MethodPost, "/v1/videos/video-1/check", clientKey, unknownPath.Code, unknownPath.Body.String())
	expectReply(t, live, http.MethodPost, "/v1/admin/devshards/7/checks/40", adminKey, unknownPath.Code, unknownPath.Body.String())
}
