package inference

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	inferenceTypes "github.com/productscience/inference/x/inference/types"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"common/chain"
	mlnodeclient "common/nodemanager"
	nmgen "common/nodemanager/gen"
	"common/storage/payloads"
	devshardpkg "devshard"
)

const (
	contentChunk = `data: {"choices":[{"index":0,"delta":{"content":"Hi"},"finish_reason":null}]}`
	doneLine     = `data: [DONE]`
	endUsage     = `data: {"choices":[],"usage":{"prompt_tokens":12,"completion_tokens":2}}`
	scoredChunk  = `data: {"choices":[{"index":0,"delta":{"content":"Hi"},"logprobs":{"content":[{"token":"13","logprob":-0.25,"top_logprobs":[{"token":"13","logprob":-0.25}]}]},"finish_reason":null}]}`
)

func notGeneratingPoC(context.Context) bool { return false }

func endedChunk(reason string) string {
	return `data: {"choices":[{"index":0,"delta":{},"finish_reason":"` + reason + `"}]}`
}

// chainAt answers the epoch query at a height of an epoch whose PoC starts at block 1000: generation until 1080, its wind down until 1100, validation from 1110 until 1210.
func chainAt(height int64) *fakeEpochInfo {
	return &fakeEpochInfo{response: &inferenceTypes.QueryEpochInfoResponse{
		BlockHeight: height,
		LatestEpoch: inferenceTypes.Epoch{Index: 2, PocStartBlockHeight: 1000},
		Params:      inferenceTypes.Params{EpochParams: &inferenceTypes.EpochParams{EpochLength: 1000, EpochMultiplier: 1, PocStageDuration: 100, PocValidationDelay: 10, PocValidationDuration: 100}},
	}}
}

func confirmationAt(phase inferenceTypes.ConfirmationPoCPhase) *fakeEpochInfo {
	chain := chainAt(1500)
	chain.response.ActiveConfirmationPocEvent = &inferenceTypes.ConfirmationPoCEvent{Phase: phase}
	return chain
}

type fakeEpochInfo struct {
	response *inferenceTypes.QueryEpochInfoResponse
	err      error
	calls    int
	deadline time.Time
}

func (f *fakeEpochInfo) EpochInfo(ctx context.Context, _ *inferenceTypes.QueryEpochInfoRequest, _ ...grpc.CallOption) (*inferenceTypes.QueryEpochInfoResponse, error) {
	f.calls++
	f.deadline, _ = ctx.Deadline()
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return f.response, f.err
}

const unfinishedPrompt = `{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`

func executeUpstream(store PayloadStore, contentType, body string, writer http.ResponseWriter, mayBeCutByPoC func(context.Context) bool) (*devshardpkg.ExecuteResult, error) {
	return executePrompt(store, unfinishedPrompt, contentType, body, writer, mayBeCutByPoC)
}

func executePrompt(store PayloadStore, prompt, contentType, body string, writer http.ResponseWriter, mayBeCutByPoC func(context.Context) bool) (*devshardpkg.ExecuteResult, error) {
	return executeInference(context.Background(),
		devshardpkg.ExecuteRequest{
			InferenceID: 1, EscrowID: "60453", Model: "m",
			Prompt:         []byte(prompt),
			ResponseWriter: writer,
		},
		store, 1,
		func(context.Context, string, []byte) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{contentType}}, Body: io.NopCloser(strings.NewReader(body))}, nil
		},
		fixedChainParams{}, true, fixedVocabularySize(0), mayBeCutByPoC)
}

func sseBody(lines ...string) string { return strings.Join(lines, "\n\n") + "\n\n" }

func writers() map[string]func() http.ResponseWriter {
	return map[string]func() http.ResponseWriter{
		"relayed":   func() http.ResponseWriter { return httptest.NewRecorder() },
		"no caller": func() http.ResponseWriter { return nil },
	}
}

// Test flow:
//  1. Execute against an upstream whose event stream closes with no ending, with and without a caller.
//  2. Assert the run fails as unfinished and nothing is stored.
func TestExecuteInferenceRefusesAStreamThatClosedWithoutAnEnding(t *testing.T) {
	shapes := map[string][]string{
		"content":          {contentChunk},
		"role only":        {`data: {"choices":[{"index":0,"delta":{"role":"assistant"}}]}`},
		"tool call deltas": {`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{"}}]}}]}`},
		"per chunk usage":  {`data: {"choices":[{"index":0,"delta":{"content":"Hi"}}],"usage":{"prompt_tokens":7,"completion_tokens":1}}`},
	}
	for name, lines := range shapes {
		for mode, writer := range writers() {
			t.Run(name+"/"+mode, func(t *testing.T) {
				store := &recordingPayloadStore{}
				_, err := executeUpstream(store, "text/event-stream", sseBody(lines...), writer(), notGeneratingPoC)
				require.ErrorIs(t, err, errUnfinishedResponse)
				require.Nil(t, store.responsePayload, "a refused stream must not be stored")
			})
		}
	}
}

// Test flow:
//  1. Execute against each way an answer ends, streamed or plain JSON, with and without a caller.
//  2. Assert every run returns a result to sign and none asks the chain for its phase.
func TestExecuteInferenceSignsEveryAnswerThatEnded(t *testing.T) {
	const usage = `data: {"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":1}}`
	shapes := map[string][]string{
		"stop":                       {contentChunk, endedChunk("stop"), usage, doneLine},
		"stop sequence":              {contentChunk, `data: {"choices":[{"delta":{},"finish_reason":"stop","stop_reason":"###"}]}`, doneLine},
		"length":                     {contentChunk, endedChunk("length"), doneLine},
		"tool calls":                 {contentChunk, endedChunk("tool_calls"), doneLine},
		"content filter":             {contentChunk, endedChunk("content_filter"), doneLine},
		"abort":                      {scoredChunk, endedChunk("abort"), doneLine},
		"finish reason without done": {contentChunk, endedChunk("stop")},
		"done without finish reason": {scoredChunk, doneLine},
		"usage tail without done":    {scoredChunk, usage},
		"error after content":        {contentChunk, `data: {"error":{"message":"boom"}}`},
		"error alone":                {`data: {"error":{"message":"boom"}}`, doneLine},
		"string error":               {contentChunk, `data: {"error":"boom"}`},
	}
	chain := chainAt(1500)
	engine := &Engine{epochInfo: chain}
	for name, lines := range shapes {
		for mode, writer := range writers() {
			t.Run(name+"/"+mode, func(t *testing.T) {
				result, err := executeUpstream(&recordingPayloadStore{}, "text/event-stream", sseBody(lines...), writer(), engine.mayBeCutByPoC)
				require.NoError(t, err)
				require.NotEmpty(t, result.ResponseHash)
			})
		}
	}
	for mode, writer := range writers() {
		t.Run("plain json/"+mode, func(t *testing.T) {
			result, err := executeUpstream(&recordingPayloadStore{}, "application/json",
				`{"choices":[{"index":0,"message":{"content":"Hi"},"finish_reason":"stop"}],"usage":{"prompt_tokens":7,"completion_tokens":1}}`, writer(), engine.mayBeCutByPoC)
			require.NoError(t, err)
			require.NotEmpty(t, result.ResponseHash)
		})
	}
	require.Zero(t, chain.calls)
}

// Test flow:
//  1. Execute a cut stream against each chain phase, and against a query that fails.
//  2. Assert the chain is asked once, under a bounded deadline.
//  3. Assert the answer is signed while proofs are generated or the phase is unknown, and refused and left unstored otherwise.
func TestACutStreamIsSignedOnlyWhileTheChainGeneratesProofsOrCannotSay(t *testing.T) {
	noParams := chainAt(1500)
	noParams.response.Params.EpochParams = nil
	cases := []struct {
		name   string
		chain  *fakeEpochInfo
		signed bool
	}{
		{"generation", chainAt(1010), true},
		{"generation wind down", chainAt(1090), false},
		{"validation", chainAt(1150), false},
		{"inference", chainAt(1500), false},
		{"confirmation grace period", confirmationAt(inferenceTypes.ConfirmationPoCPhase_CONFIRMATION_POC_GRACE_PERIOD), false},
		{"confirmation generation", confirmationAt(inferenceTypes.ConfirmationPoCPhase_CONFIRMATION_POC_GENERATION), true},
		{"confirmation validation", confirmationAt(inferenceTypes.ConfirmationPoCPhase_CONFIRMATION_POC_VALIDATION), false},
		{"query fails", &fakeEpochInfo{err: errors.New("chain down")}, true},
		{"query times out", &fakeEpochInfo{err: context.DeadlineExceeded}, true},
		{"answer without epoch params", noParams, true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			store := &recordingPayloadStore{}
			engine := &Engine{epochInfo: testCase.chain}

			result, err := executeUpstream(store, "text/event-stream", sseBody(scoredChunk), httptest.NewRecorder(), engine.mayBeCutByPoC)

			require.Equal(t, 1, testCase.chain.calls)
			require.False(t, testCase.chain.deadline.IsZero(), "the query must be bounded")
			require.LessOrEqual(t, time.Until(testCase.chain.deadline), pocPhaseQueryTimeout)
			if !testCase.signed {
				require.ErrorIs(t, err, errUnfinishedResponse)
				require.Nil(t, store.responsePayload)
				return
			}
			require.NoError(t, err)
			require.NotEmpty(t, result.ResponseHash)
		})
	}
}

// Test flow:
//  1. Execute a cut stream while proofs are generated: one with no scored token, one shorter than the request's min_tokens, one that reaches it.
//  2. Assert only the one a validator would accept is signed, and the others are left unstored.
func TestACutStreamAValidatorWouldFailIsNotSigned(t *testing.T) {
	const atLeastTwo = `{"model":"m","stream":true,"min_tokens":2,"messages":[{"role":"user","content":"hi"}]}`
	cases := []struct {
		name   string
		prompt string
		lines  []string
		signed bool
	}{
		{"role only", unfinishedPrompt, []string{`data: {"choices":[{"index":0,"delta":{"role":"assistant"}}]}`}, false},
		{"below min_tokens", atLeastTwo, []string{scoredChunk}, false},
		{"at min_tokens", atLeastTwo, []string{scoredChunk, scoredChunk}, true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			store := &recordingPayloadStore{}
			engine := &Engine{epochInfo: chainAt(1010)}

			_, err := executePrompt(store, testCase.prompt, "text/event-stream", sseBody(testCase.lines...), nil, engine.mayBeCutByPoC)

			if !testCase.signed {
				require.ErrorIs(t, err, errUnfinishedResponse)
				require.Nil(t, store.responsePayload)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, store.responsePayload)
		})
	}
}

type deafEpochInfo struct{ release chan struct{} }

func (d deafEpochInfo) EpochInfo(context.Context, *inferenceTypes.QueryEpochInfoRequest, ...grpc.CallOption) (*inferenceTypes.QueryEpochInfoResponse, error) {
	<-d.release
	return nil, errors.New("released")
}

// Test flow:
//  1. Ask for the phase through a chain client that ignores its context, on a fake clock.
//  2. Assert the answer comes back as unknown exactly at the query timeout.
func TestTheChainPhaseQueryIsBoundedForAClientThatIgnoresItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		defer close(release)
		engine := &Engine{epochInfo: deafEpochInfo{release}}
		asked := time.Now()

		require.True(t, engine.mayBeCutByPoC(context.Background()))
		require.Equal(t, pocPhaseQueryTimeout, time.Since(asked))
	})
}

// Test flow:
//  1. Ask for the phase on behalf of a caller that has already gone.
//  2. Assert the chain's own answer decides, not the caller's cancellation.
func TestTheChainPhaseIsReadForACallerThatLeft(t *testing.T) {
	gone, cancel := context.WithCancel(context.Background())
	cancel()

	require.False(t, (&Engine{epochInfo: chainAt(1500)}).mayBeCutByPoC(gone))
}

// Test flow:
//  1. Execute a cut stream while the chain generates proofs.
//  2. Move the chain to inference and recover it through stored-only recovery and through a run that lost the store race.
//  3. Assert both rebuild the result first signed.
func TestACutStreamSignedDuringProofsIsSignedAgainAfterThem(t *testing.T) {
	store := payloads.NewFileStorage(t.TempDir())
	chain := chainAt(1010)
	engine := &Engine{epochInfo: chain}
	signed, err := executeUpstream(store, "text/event-stream", sseBody(scoredChunk), nil, engine.mayBeCutByPoC)
	require.NoError(t, err)
	chain.response = chainAt(1500).response

	t.Run("stored only recovery", func(t *testing.T) {
		req := recoveryRequest(t, devshardpkg.RecoveryStoredOnly, 1)
		req.EscrowID = "60453"

		recovered, err := recoverStoredExecution(context.Background(), req, store, 1)
		require.NoError(t, err)
		require.Equal(t, signed, recovered)
	})
	t.Run("lost the store race", func(t *testing.T) {
		second, err := executeUpstream(store, "text/event-stream", sseBody(contentChunk, endedChunk("stop"), doneLine), httptest.NewRecorder(), engine.mayBeCutByPoC)
		require.NoError(t, err)
		require.Equal(t, signed, second)
	})
}

// Test flow:
//  1. Run an engine whose dapi is unreachable against a node that closes the stream without an ending.
//  2. Assert Execute signs it while the chain generates proofs and refuses it in the inference phase.
func TestExecuteWithoutDapiAsksTheChainAboutACutStream(t *testing.T) {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseBody(scoredChunk))
	}))
	defer node.Close()
	dapi := startEngineMLClient(t, &engineMockNM{
		acquireFunc: func(context.Context, *nmgen.AcquireMLNodeRequest) (*nmgen.AcquireMLNodeResponse, error) {
			return nil, status.Error(codes.Unavailable, "dapi down")
		},
	})
	nodes := mlnodeclient.NewManager(time.Hour)
	nodes.Observe("m", "node-1", node.URL)
	phase := new(chain.Phase)
	phase.SetEpoch(5)
	execute := func(epochInfo EpochInfoQuerier) error {
		engine := NewEngine(dapi, nodes, nil, &memoryPayloads{}, fixedChainParams{}, phase, true, nil, epochInfo)
		_, err := engine.Execute(context.Background(), recoveryRequest(t, devshardpkg.RecoveryNone, 5))
		return err
	}

	require.NoError(t, execute(chainAt(1010)))
	require.ErrorIs(t, execute(chainAt(1500)), errUnfinishedResponse)
}
