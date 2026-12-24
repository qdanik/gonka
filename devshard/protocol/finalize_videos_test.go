package protocol

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"devshard"
	"devshard/host"
	"devshard/internal/testutil"
	"devshard/types"
	"devshard/user"
)

const (
	openVideoHosts   = 7
	openVideoBalance = 1_000_000
	openVideoPrompt  = `{"max_tokens":50,"model":"llama","prompt":"a cat"}`
	longTimeout      = int64(100_000)
)

type unfinishedEngine struct{ devshard.InferenceEngine }

func (unfinishedEngine) Execute(ctx context.Context, request devshard.ExecuteRequest) (*devshard.ExecuteResult, error) {
	select {
	case <-request.SessionEnded:
		return &devshard.ExecuteResult{ResponseHash: testutil.TestResponseHash, ServedHash: testutil.TestServedHash}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

type openVideos struct {
	*httpTestEnv
	isDown []atomic.Bool
}

func openVideoEnv(t *testing.T, executionTimeout int64) *openVideos {
	t.Helper()
	config := testutil.DefaultConfig(openVideoHosts)
	config.ExecutionTimeout = executionTimeout
	env := &openVideos{
		httpTestEnv: setupHTTPEnvEngine(t, openVideoHosts, openVideoBalance, 100, false, unfinishedEngine{}, config),
		isDown:      make([]atomic.Bool, openVideoHosts),
	}
	for i, server := range env.httpServers {
		serve := server.Config.Handler
		server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if env.isDown[i].Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			serve.ServeHTTP(w, r)
		})
	}
	return env
}

func unfinishedParams(prompt string) user.InferenceParams {
	params := defaultParams()
	params.Prompt = []byte(prompt)
	params.InputLength = uint64(len(prompt))
	return params
}

func startUnfinished(t *testing.T, env *openVideos, prompt string) uint64 {
	t.Helper()
	params := unfinishedParams(prompt)
	prepared, err := env.session.PrepareInference(t.Context(), params)
	require.NoError(t, err)
	executor, nonce := prepared.HostIdx(), prepared.Nonce()
	payload := &host.InferencePayload{Prompt: params.Prompt, Model: params.Model, InputLength: params.InputLength, MaxTokens: params.MaxTokens, StartedAt: params.StartedAt}
	receipt, _, _, err := env.clients[executor].ChallengeReceipt(t.Context(), nonce, payload, env.session.Diffs())
	require.NoError(t, err)
	confirm := findConfirmStart(env.hosts[executor].MempoolTxs(), nonce)
	require.NotNil(t, confirm)
	require.NoError(t, env.session.ProcessResponse(executor, &host.HostResponse{Receipt: receipt, ConfirmedAt: confirm.GetConfirmStart().ConfirmedAt}, nonce))
	require.NoError(t, env.session.SendPendingDiff(t.Context()))
	requireRecord(t, env.session, nonce, types.StatusStarted)
	return nonce
}

func requireRecord(t *testing.T, session *user.Session, nonce uint64, want types.InferenceStatus) {
	t.Helper()
	record, isLive := session.StateMachine().GetInference(nonce)
	require.True(t, isLive)
	require.Equal(t, want, record.Status)
}

func listVideos(session *user.Session, nonces ...uint64) {
	session.SetVideoNonces(func(context.Context) ([]uint64, error) { return nonces, nil })
}

// Test flow:
//  1. Start one video, or one text, that is still being made, on seven hosts over HTTP, with its execution timeout passed or still ahead.
//  2. Leave the executor honest, take it down, or let it answer with a finish somebody else signed; then finalize.
//  3. Expect no pay and no miss from an honest executor, and no pay and one miss from the other two.
//  4. Expect a text, and a video nobody listed, paid in full without a miss, as the drain does.
//  5. Give every host that is up the diffs it missed, and expect it to reach the settlement state of the session.
func TestFinalizeSettlesAnUnfinishedVideo(t *testing.T) {
	const honest, silent, lying = "honest", "silent", "lying"
	for name, testCase := range map[string]struct {
		prompt     string
		timeout    int64
		executor   string
		isUnlisted bool
		wantMissed uint32
		wantPaid   bool
	}{
		"honest executor":              {prompt: openVideoPrompt, executor: honest},
		"honest executor, young video": {prompt: openVideoPrompt, executor: honest, timeout: longTimeout},
		"silent executor":              {prompt: openVideoPrompt, executor: silent, wantMissed: 1},
		"lying executor":               {prompt: openVideoPrompt, executor: lying, wantMissed: 1},
		"overdue text":                 {prompt: string(testutil.TestPrompt), executor: silent, isUnlisted: true, wantPaid: true},
		"unlisted video":               {prompt: openVideoPrompt, executor: silent, isUnlisted: true, wantPaid: true},
	} {
		t.Run(name, func(t *testing.T) {
			env := openVideoEnv(t, testCase.timeout)
			nonce := startUnfinished(t, env, testCase.prompt)
			record, _ := env.session.StateMachine().GetInference(nonce)
			executor := int(record.ExecutorSlot)
			switch testCase.executor {
			case silent:
				env.isDown[executor].Store(true)
			case lying:
				env.isDown[executor].Store(true)
				forger := &forgingExecutor{}
				routeExecutorTo(env.httpTestEnv, executor, forger.serve(t, env.httpTestEnv, executor))
			}
			if testCase.isUnlisted {
				listVideos(env.session)
			} else {
				listVideos(env.session, nonce)
			}

			require.NoError(t, env.session.Finalize(t.Context()))

			settled := env.session.StateMachine().SnapshotState()
			require.Equal(t, types.PhaseSettlement, settled.Phase)
			stats := settled.HostStats[record.ExecutorSlot]
			require.Equal(t, testCase.wantMissed, stats.Missed)
			wantCost := uint64(0)
			if testCase.wantPaid {
				wantCost = record.ReservedCost
			}
			require.Equal(t, wantCost, stats.Cost)
			requireSameSettlement(t, env, executor, testCase.executor == honest)
		})
	}
}

func requireSameSettlement(t *testing.T, env *openVideos, executor int, isExecutorUp bool) {
	t.Helper()
	want, err := env.session.StateMachine().ComputeStateRoot()
	require.NoError(t, err)
	for i, h := range env.hosts {
		if i == executor && !isExecutorUp {
			continue
		}
		answer, err := h.HandleRequest(t.Context(), host.HostRequest{Diffs: env.session.Diffs(), Nonce: env.session.Nonce()})
		require.NoError(t, err)
		require.Equal(t, want, answer.StateHash, "host %d", i)
	}
}

// Test flow:
//  1. Start two videos on different hosts, take both hosts down, and finalize with a lookup that cancels the first finalize when it is asked.
//  2. Assert that finalize fails with the session still finalizing and both videos started.
//  3. Finalize again; assert it settles, the last diff times both videos out, and each host has one miss and no pay.
func TestAFinalizeCutShortStillSettlesItsVideos(t *testing.T) {
	env := openVideoEnv(t, 0)
	nonces := []uint64{startUnfinished(t, env, openVideoPrompt), startUnfinished(t, env, openVideoPrompt)}
	var executors []uint32
	for _, nonce := range nonces {
		record, _ := env.session.StateMachine().GetInference(nonce)
		executors = append(executors, record.ExecutorSlot)
		env.isDown[record.ExecutorSlot].Store(true)
	}
	require.NotEqual(t, executors[0], executors[1])
	ctx, cancel := context.WithCancel(t.Context())
	env.session.SetVideoNonces(func(context.Context) ([]uint64, error) {
		cancel()
		return nonces, nil
	})

	require.ErrorIs(t, env.session.Finalize(ctx), context.Canceled)

	require.Equal(t, types.PhaseFinalizing, env.session.StateMachine().Phase())
	for _, nonce := range nonces {
		requireRecord(t, env.session, nonce, types.StatusStarted)
	}
	require.NoError(t, env.session.Finalize(t.Context()))
	settled := env.session.StateMachine().SnapshotState()
	require.Equal(t, types.PhaseSettlement, settled.Phase)
	var timedOut []uint64
	for _, diff := range env.session.Diffs() {
		if diff.Nonce != settled.LatestNonce {
			continue
		}
		for _, tx := range diff.Txs {
			timedOut = append(timedOut, tx.GetTimeoutInference().GetInferenceId())
		}
	}
	require.ElementsMatch(t, nonces, timedOut)
	for _, executor := range executors {
		require.EqualValues(t, 1, settled.HostStats[executor].Missed)
		require.Zero(t, settled.HostStats[executor].Cost)
	}
}

// Test flow:
//  1. Start a video and ask the other hosts for a timeout long after it: an honest executor proves the video, one that is down cannot.
//  2. Assert no vote and no recovered finish in the first case, and enough votes in the second.
//  3. Ask the same of a text; assert its honest executor gets the votes too.
func TestARunningVideoIsNotAMissWhileTheSessionIsActive(t *testing.T) {
	for name, testCase := range map[string]struct {
		prompt      string
		isDown      bool
		wantTimeout bool
	}{
		"video":                 {prompt: openVideoPrompt},
		"video, executor down":  {prompt: openVideoPrompt, isDown: true, wantTimeout: true},
		"text, executor honest": {prompt: string(testutil.TestPrompt), wantTimeout: true},
	} {
		t.Run(name, func(t *testing.T) {
			env := openVideoEnv(t, 0)
			nonce := startUnfinished(t, env, testCase.prompt)
			record, _ := env.session.StateMachine().GetInference(nonce)
			if testCase.isDown {
				env.isDown[record.ExecutorSlot].Store(true)
			}

			votes, recovery, _, err := env.session.CollectTimeoutVotes(t.Context(), nonce, types.TimeoutReason_TIMEOUT_REASON_EXECUTION, nil, env.session.TimeoutVerifiers(), env.session.Diffs())

			require.NoError(t, err)
			require.Equal(t, testCase.wantTimeout, env.session.HasSufficientTimeoutVotes(votes))
			require.Nil(t, findFinish(recovery, nonce))
		})
	}
}

// Test flow:
//  1. Start a video on a host, and ask the host for its receipt over the wire the way a voter does, with a prompt and with diffs.
//  2. Assert only the voter's question, with neither, is answered with the video's prompt.
func TestOnlyAVotersQuestionIsAnsweredWithTheVideo(t *testing.T) {
	env := openVideoEnv(t, 0)
	nonce := startUnfinished(t, env, openVideoPrompt)
	record, _ := env.session.StateMachine().GetInference(nonce)
	executor := env.clients[record.ExecutorSlot]
	params := unfinishedParams(openVideoPrompt)
	payload := &host.InferencePayload{Prompt: params.Prompt, Model: params.Model, InputLength: params.InputLength, MaxTokens: params.MaxTokens, StartedAt: params.StartedAt}

	_, _, video, err := executor.ChallengeReceipt(t.Context(), nonce, nil, nil)
	require.NoError(t, err)
	require.JSONEq(t, openVideoPrompt, string(video))
	_, _, video, err = executor.ChallengeReceipt(t.Context(), nonce, payload, nil)
	require.NoError(t, err)
	require.Empty(t, video)
	_, _, video, err = executor.ChallengeReceipt(t.Context(), nonce, nil, env.session.Diffs())
	require.NoError(t, err)
	require.Empty(t, video)
}
