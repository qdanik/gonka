package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"devshard"
	"devshard/cmd/gateway/checks"
	"devshard/cmd/gateway/journal"
	"devshard/cmd/gateway/metrics"
	"devshard/cmd/gateway/registry"
	"devshard/cmd/gateway/store"
	"devshard/host"
	"devshard/internal/statetest"
	"devshard/internal/testutil"
	"devshard/signing"
	"devshard/stub"
	"devshard/transport"
	"devshard/types"
	"devshard/user"
)

const (
	pathEscrow  = "7"
	pathBalance = uint64(1_000_000_000)
)

type servedHost struct {
	*user.InProcessClient
	server *transport.Server
}

func (h servedHost) RequestCheck(_ context.Context, inferenceID uint64, diffs []types.Diff) (host.CheckAnswer, error) {
	return h.server.ServeRequestCheck(inferenceID, diffs), nil
}

func (h servedHost) GetMempool(ctx context.Context) ([]*types.DevshardTx, error) {
	return h.server.ServeGetMempool(ctx)
}

type liveEscrow struct {
	session *user.Session
	handle  registry.EscrowSession
	service *checks.Service
}

func (e *liveEscrow) HoldSession(escrowID string) (checks.Session, func(), bool) {
	return e.handle.(checks.Session), func() {}, escrowID == pathEscrow
}

func newLiveEscrow(t *testing.T, replay devshard.ValidationEngine, slotsPerHost ...int) *liveEscrow {
	t.Helper()
	signers := make([]*signing.Secp256k1Signer, len(slotsPerHost))
	for i := range signers {
		signers[i] = testutil.MustGenerateKey(t)
	}
	owner := testutil.MustGenerateKey(t)
	group := testutil.MakeMultiSlotGroup(signers, slotsPerHost)
	settings := types.SessionConfig{
		RefusalTimeout: 60, ExecutionTimeout: 1200, TokenPrice: 1, VoteThreshold: uint32(len(group)) / 2,
		InferenceSealGraceNonces: 1000, InferenceSealGraceSeconds: 3600,
	}
	verifier := signing.NewSecp256k1Verifier()
	byAddress := make(map[string]user.HostClient, len(signers))
	for _, signer := range signers {
		machine := statetest.MustStateMachine(t, pathEscrow, settings, group, pathBalance, owner.Address(), verifier)
		live, err := host.NewHost(machine, signer, stub.NewInferenceEngine(), pathEscrow, group, nil, host.WithValidator(replay), host.WithEpochID(1))
		require.NoError(t, err)
		live.Start()
		t.Cleanup(live.Close)
		server, err := transport.NewServer(live, testutil.MustMemoryStore(t, pathEscrow, owner.Address(), settings, group, pathBalance), verifier, owner.Address())
		require.NoError(t, err)
		byAddress[signer.Address()] = servedHost{InProcessClient: &user.InProcessClient{Host: live}, server: server}
	}
	clients := make([]user.HostClient, len(group))
	for i, slot := range group {
		clients[i] = byAddress[slot.ValidatorAddress]
	}
	machine := statetest.MustStateMachine(t, pathEscrow, settings, group, pathBalance, owner.Address(), verifier)
	session, err := user.NewSession(machine, owner, pathEscrow, group, clients, verifier)
	require.NoError(t, err)
	escrow := &liveEscrow{session: session, handle: registry.NewSessionHandle(session, machine)}
	opened, err := store.Open(t.TempDir())
	require.NoError(t, err)
	t.Cleanup(func() { _ = opened.Close() })
	events := journal.New(journal.Settings{})
	t.Cleanup(func() { _ = events.Close() })
	escrow.service = checks.New(checks.Deps{
		Store: opened, Escrows: escrow, Recorder: metrics.NewRequestedCheckRecorder(metrics.New()), Narrator: events,
		Retention: 24 * time.Hour, Now: time.Now,
	})
	escrow.service.Start(t.Context())
	t.Cleanup(escrow.service.Stop)
	return escrow
}

func (e *liveEscrow) answer(t *testing.T) uint64 {
	t.Helper()
	response, err := e.session.SendInference(t.Context(), user.InferenceParams{
		Model: "llama", Prompt: testutil.TestPrompt, InputLength: 100, MaxTokens: testutil.TestMaxTokens, StartedAt: time.Now().Unix(),
	})
	require.NoError(t, err)
	return response.Nonce
}

// Test flow:
//  1. Serve a client an answer from a real host in a group of five, while every other host's replay says it is invalid.
//  2. Let the client send it to a check, and pass one interval for the call and one for the result.
//  3. Expect the client to read an opened vote with one vote against, or its end if the votes came in the same pass.
//  4. Pass two more intervals and expect "invalidated" and the cost back in the escrow.
func TestAClientCallOpensAVote(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		escrow := newLiveEscrow(t, &stub.ValidationEngine{Valid: false}, 1, 1, 1, 1, 1)
		live := newHarnessWithChecks(t, escrow.service)
		nonce := escrow.answer(t)
		require.NoError(t, escrow.session.DrainUnpinnedPending(t.Context()))
		serveChat(t, live, nonce)
		paid := escrow.handle.SnapshotStateNoInferences().Balance

		expectReply(t, live, http.MethodPost, "/v1/requests/request-1/check", clientKey, http.StatusAccepted, "")
		time.Sleep(61 * time.Second)
		synctest.Wait()
		verdict := readVerdict(t, live, "/v1/requests/request-1/check", clientKey)
		require.Equal(t, store.CheckVoteOpen, verdict.State)
		require.EqualValues(t, 1, verdict.VotesInvalid)

		time.Sleep(time.Minute)
		synctest.Wait()
		verdict = readVerdict(t, live, "/v1/requests/request-1/check", clientKey)
		require.Equal(t, store.CheckInvalidated, verdict.State)
		require.Greater(t, verdict.VotesInvalid, verdict.VoteThreshold)
		require.Greater(t, escrow.handle.SnapshotStateNoInferences().Balance, paid)
	})
}

type unjudgingReplay struct{}

func (unjudgingReplay) Validate(context.Context, devshard.ValidateRequest) (*devshard.ValidateResult, error) {
	return nil, devshard.ErrValidationNotComparable
}

// Test flow:
//  1. Finish a client's video in a group of five real hosts that find it right, find it wrong without a vote as in this version, or find it wrong with a vote.
//  2. Let the client send it to a check by the video's id and run enough steps for every host to be asked.
//  3. Expect "valid", "no host could check" without a single vote, and "invalidated".
func TestAClientChecksItsVideoToTheEnd(t *testing.T) {
	for name, test := range map[string]struct {
		replay devshard.ValidationEngine
		want   store.CheckState
	}{
		"right":                {&stub.ValidationEngine{Valid: true}, store.CheckValid},
		"wrong without a vote": {unjudgingReplay{}, store.CheckNoHostCouldCheck},
		"wrong with a vote":    {&stub.ValidationEngine{Valid: false}, store.CheckInvalidated},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				escrow := newLiveEscrow(t, test.replay, 1, 1, 1, 1, 1)
				live := newHarnessWithChecks(t, escrow.service)
				video := aVideo("video-1", idOfAPIKey(clientKey), store.VideoCompleted)
				video.EscrowID, video.Nonce = pathEscrow, escrow.answer(t)
				live.videos.records[video.ID] = video
				require.NoError(t, escrow.session.DrainUnpinnedPending(t.Context()))

				expectReply(t, live, http.MethodPost, "/v1/videos/video-1/check", clientKey, http.StatusAccepted, "")
				time.Sleep(5 * time.Minute)
				synctest.Wait()

				verdict := readVerdict(t, live, "/v1/videos/video-1/check", clientKey)
				require.Equal(t, test.want, verdict.State)
				if test.want == store.CheckNoHostCouldCheck {
					require.Zero(t, verdict.VotesValid+verdict.VotesInvalid)
				}
			})
		})
	}
}

func readVerdict(t *testing.T, live *harness, target, key string) operatorCheckResponse {
	t.Helper()
	reply := live.request(t, http.MethodGet, target, "", bearer(key))
	require.Equal(t, http.StatusOK, reply.Code, reply.Body)
	var verdict operatorCheckResponse
	require.NoError(t, json.Unmarshal(reply.Body.Bytes(), &verdict))
	return verdict
}

// Test flow:
//  1. Finish five answers of one executor in a group of 16 single-slot hosts, and in one of three hosts with many slots.
//  2. Send all five to a check at once and run enough steps for every host to be asked.
//  3. Expect the hosts' allowance, 3 and one per four finished answers, used up in full: four "valid", and the fifth without a host.
//  4. Expect the four spread over as many hosts as the group has beside the executor.
func TestTheOrderOfAskingUsesTheWholeAllowance(t *testing.T) {
	groups := map[string]struct {
		slots    []int
		checkers int
	}{
		"16 hosts with one slot": {slots: []int{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1}, checkers: 4},
		"3 hosts with 16 slots":  {slots: []int{5, 6, 5}, checkers: 2},
	}
	for name, test := range groups {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				escrow := newLiveEscrow(t, &stub.ValidationEngine{Valid: true}, test.slots...)
				live := newHarnessWithChecks(t, escrow.service)
				group := escrow.handle.SnapshotStateNoInferences().Group
				executor := group[0].ValidatorAddress
				var answers []uint64
				for len(answers) < 5 {
					nonce := escrow.answer(t)
					if group[nonce%uint64(len(group))].ValidatorAddress == executor {
						answers = append(answers, nonce)
					}
				}
				require.NoError(t, escrow.session.DrainUnpinnedPending(t.Context()))
				for _, nonce := range answers {
					expectReply(t, live, http.MethodPost, fmt.Sprintf("/v1/admin/devshards/7/checks/%d", nonce), adminKey, http.StatusAccepted, "")
				}
				time.Sleep(3 * time.Minute)
				synctest.Wait()
				states, checkers := map[store.CheckState]int{}, map[string]bool{}
				for _, nonce := range answers {
					verdict := readVerdict(t, live, fmt.Sprintf("/v1/admin/devshards/7/checks/%d", nonce), adminKey)
					states[verdict.State]++
					for address, answer := range verdict.HostAnswers {
						if answer == "taken" {
							checkers[address] = true
						}
					}
				}
				require.Equal(t, map[store.CheckState]int{store.CheckValid: 4, store.CheckNoHostCouldCheck: 1}, states)
				require.Len(t, checkers, test.checkers)
				require.NotContains(t, checkers, executor)
			})
		})
	}
}
