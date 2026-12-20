package poc

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"decentralized-api/cosmosclient"
	"decentralized-api/mlnodelink"
	"decentralized-api/mlnodelink/mlnodeapi"
	"decentralized-api/poc/earlyshare"

	"github.com/productscience/inference/x/inference/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// stubProofFetcher implements proofFetcher and returns a fixed set of artifacts.
type stubProofFetcher struct {
	artifacts []VerifiedArtifact
	calls     int
}

func (s *stubProofFetcher) FetchAndVerifyProofs(_ context.Context, _ string, _ ProofRequest) ([]VerifiedArtifact, error) {
	s.calls++
	return s.artifacts, nil
}

func (s *stubProofFetcher) FetchAndVerifyProofsByNonce(_ context.Context, _ string, _ ProofByNonceRequest) ([]VerifiedArtifact, error) {
	return s.artifacts, nil
}

type failingProofFetcher struct {
	err error
}

func (f *failingProofFetcher) FetchAndVerifyProofs(_ context.Context, _ string, _ ProofRequest) ([]VerifiedArtifact, error) {
	return nil, f.err
}

func (f *failingProofFetcher) FetchAndVerifyProofsByNonce(_ context.Context, _ string, _ ProofByNonceRequest) ([]VerifiedArtifact, error) {
	return nil, f.err
}

// cancellingProofFetcher cancels the validation context before failing, mimicking the
// phase watcher ending the window while a fetch is in flight.
type cancellingProofFetcher struct {
	cancel context.CancelFunc
	err    error
}

func (f *cancellingProofFetcher) FetchAndVerifyProofs(_ context.Context, _ string, _ ProofRequest) ([]VerifiedArtifact, error) {
	f.cancel()
	return nil, f.err
}

func (f *cancellingProofFetcher) FetchAndVerifyProofsByNonce(_ context.Context, _ string, _ ProofByNonceRequest) ([]VerifiedArtifact, error) {
	f.cancel()
	return nil, f.err
}

// stubLink implements validationLink for tests: it lists executors per model and records the dispatched jobs.
type stubLink struct {
	executors     map[string][]mlnodelink.NodeID
	dispatchError error

	mutex           sync.Mutex
	jobs            []mlnodelink.ValidationJob
	dispatchedTo    []mlnodelink.NodeID
	executorQueries int
	queriedModels   []string
}

const stubExecutor mlnodelink.NodeID = "node-1"

// linkWithExecutors returns a link that lists the given nodes as executors of model.
func linkWithExecutors(model string, nodes ...mlnodelink.NodeID) *stubLink {
	return &stubLink{executors: map[string][]mlnodelink.NodeID{model: nodes}}
}

func (s *stubLink) ValidationExecutors(model string) []mlnodelink.NodeID {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.executorQueries++
	s.queriedModels = append(s.queriedModels, model)
	return s.executors[model]
}

func (s *stubLink) DispatchValidation(_ context.Context, node mlnodelink.NodeID, job mlnodelink.ValidationJob) error {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	if s.dispatchError != nil {
		return s.dispatchError
	}
	s.jobs = append(s.jobs, job)
	s.dispatchedTo = append(s.dispatchedTo, node)
	return nil
}

// failingDispatchLink returns a link with an executor whose dispatch always fails.
func failingDispatchLink() *stubLink {
	link := linkWithExecutors("test-model", stubExecutor)
	link.dispatchError = errors.New("ML node unavailable")
	return link
}

// instantAfter is an injected clock whose delays have already passed.
func instantAfter(time.Duration) <-chan time.Time {
	fired := make(chan time.Time, 1)
	fired <- time.Time{}
	return fired
}

// runValidateParticipant is a helper that runs validateParticipant with fixed
// test fixtures and returns the captured GenerateV2 request.
func runValidateParticipant(t *testing.T, pocParams *types.PocParams, artifact VerifiedArtifact) *mlnodeapi.PoCGenerateRequestV2 {
	t.Helper()
	link := linkWithExecutors("test-model", stubExecutor)

	v := &OffChainValidator{
		link:        link,
		callbackUrl: "http://callback",
	}

	// Stub returns one artifact; nonce=1, count=100 -> porosity=0.01, well below threshold.
	stub := &stubProofFetcher{
		artifacts: []VerifiedArtifact{artifact},
	}

	work := participantWork{
		address: "cosmos1test",
		modelId: "test-model",
		pubKey:  "testpubkey",
		count:   100,
		url:     "http://participant",
	}

	nodeCounter := 0
	result := v.validateParticipant(
		context.Background(),
		0, &work, stub,
		&nodeCounter,
		1000, "sampling-hash", "start-hash",
		pocParams, 1,
		nil,
	)

	require.Equal(t, validateDispatched, result)

	require.Len(t, link.jobs, 1, "the validation job should be dispatched once")
	require.Equal(t, mlnodelink.JobKey{Stage: 1000, Model: "test-model", Validatee: "testpubkey"}, link.jobs[0].Key)
	return &link.jobs[0].Request
}

// TestValidateParticipant_StrongerRngPropagated asserts that PocStrongerRng from
// PocParams reaches the GenerateV2 call sent to the ML node during validation.
func TestValidateParticipant_StrongerRngPropagated(t *testing.T) {
	artifact := VerifiedArtifact{LeafIndex: 0, Nonce: 1, VectorB64: ""}
	t.Run("enabled", func(t *testing.T) {
		params := testModelPocParams()
		params.PocStrongerRngEnabled = true
		req := runValidateParticipant(t, params, artifact)
		assert.True(t, req.PocStrongerRng, "PocStrongerRng must be forwarded to GenerateV2 when enabled")
	})

	t.Run("disabled", func(t *testing.T) {
		req := runValidateParticipant(t, testModelPocParams(), artifact)
		assert.False(t, req.PocStrongerRng, "PocStrongerRng must be forwarded to GenerateV2 when disabled")
	})
}

// TestValidateParticipant_DecodeSchemePropagated asserts that a frozen DECODE
// scheme unpacks the stored trajectory; N set under PREFILL does not.
func TestValidateParticipant_DecodeSchemePropagated(t *testing.T) {
	packed := base64.StdEncoding.EncodeToString([]byte{1, 2, 3})
	artifact := VerifiedArtifact{LeafIndex: 0, Nonce: 1, VectorB64: packed}

	t.Run("decode", func(t *testing.T) {
		params := testModelPocParams()
		params.PocScheme = types.PocScheme_POC_SCHEME_DECODE
		params.Models[0].Schemes = []*types.PocSchemeParams{{
			Scheme:      types.PocScheme_POC_SCHEME_DECODE,
			SeqLen:      128,
			DecodeSteps: 64,
			StatTest: &types.PoCStatTestParams{
				DistThreshold:   types.DecimalFromFloat(0.03),
				PMismatch:       types.DecimalFromFloat(0.1),
				PValueThreshold: types.DecimalFromFloat(0.05),
			},
		}}
		req := runValidateParticipant(t, params, artifact)
		assert.True(t, req.Params.Decode)
		assert.Equal(t, int64(128), req.Params.SeqLen)
		assert.Equal(t, int64(64), req.Params.MaxTokens)
		require.Len(t, req.Validation.Artifacts, 1)
		assert.Equal(t, []int{1, 2, 3}, req.Validation.Artifacts[0].KPointsSteps)
		assert.Equal(t, "", req.Validation.Artifacts[0].VectorB64)
		assert.InDelta(t, 0.03, req.StatTest.DistThreshold, 1e-9)
	})

	t.Run("prefill ignores the decode block", func(t *testing.T) {
		params := testModelPocParams()
		params.Models[0].Schemes = []*types.PocSchemeParams{
			{Scheme: types.PocScheme_POC_SCHEME_PREFILL, SeqLen: 128},
			{Scheme: types.PocScheme_POC_SCHEME_DECODE, SeqLen: 256, DecodeSteps: 64},
		}
		req := runValidateParticipant(t, params, artifact)
		assert.False(t, req.Params.Decode)
		assert.Equal(t, int64(128), req.Params.SeqLen)
		assert.Equal(t, int64(0), req.Params.MaxTokens)
		require.Len(t, req.Validation.Artifacts, 1)
		assert.Nil(t, req.Validation.Artifacts[0].KPointsSteps)
		assert.Equal(t, packed, req.Validation.Artifacts[0].VectorB64)
	})

	t.Run("prefill", func(t *testing.T) {
		req := runValidateParticipant(t, testModelPocParams(), artifact)
		assert.False(t, req.Params.Decode)
		assert.Equal(t, int64(0), req.Params.MaxTokens)
		require.Len(t, req.Validation.Artifacts, 1)
		assert.Nil(t, req.Validation.Artifacts[0].KPointsSteps)
		assert.Equal(t, packed, req.Validation.Artifacts[0].VectorB64)
	})
}

func TestWorkerReportsInvalidAfterRetryExhaustion(t *testing.T) {
	recorder := &cosmosclient.MockCosmosMessageClient{}
	recorder.On("SubmitPocValidationsV2", mock.MatchedBy(func(msg *types.MsgSubmitPocValidationsV2) bool {
		if msg.PocStageStartBlockHeight != 1000 || len(msg.Validations) != 1 {
			return false
		}
		validation := msg.Validations[0]
		return validation.ParticipantAddress == "cosmos1unresponsive" &&
			validation.ModelId == "test-model" &&
			validation.ValidatedWeight == -1
	})).Return(nil).Once()

	v := &OffChainValidator{
		recorder: recorder,
		after:    instantAfter,
		config: ValidationConfig{
			MaxRetries:   1,
			RetryBackoff: time.Millisecond,
		},
	}

	workChan := make(chan participantWork, 1)
	workChan <- participantWork{
		address: "cosmos1unresponsive",
		modelId: "test-model",
		count:   100,
		url:     "http://participant",
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dispatchedCount := 0
	failCount := 0
	abstainCount := 0
	pendingCount := 1
	var statsMu sync.Mutex

	v.worker(
		ctx,
		cancel,
		0,
		workChan,
		&failingProofFetcher{err: errors.New("participant unavailable")},
		1000,
		"sampling-hash",
		"start-hash",
		&types.PocParams{},
		1,
		nil,
		&statsMu,
		&dispatchedCount,
		&failCount,
		&abstainCount,
		&pendingCount,
	)

	require.Equal(t, 0, dispatchedCount)
	require.Equal(t, 1, failCount)
	require.Equal(t, 0, abstainCount)
	require.Equal(t, 0, pendingCount)
	recorder.AssertExpectations(t)
}

func testModelPocParams() *types.PocParams {
	return &types.PocParams{
		Models: []*types.PoCModelConfig{
			{
				ModelId:           "test-model",
				SeqLen:            256,
				StatTest:          types.DefaultPoCStatTestParams(),
				WeightScaleFactor: types.DecimalFromFloat(1.0),
			},
		},
	}
}

func testWork() participantWork {
	return participantWork{
		address: "cosmos1validatee",
		modelId: "test-model",
		pubKey:  "testpubkey",
		count:   100,
		url:     "http://participant",
	}
}

// validArtifactFetcher returns one artifact with nonce=1, which against count=100
// gives porosity 0.01 - well below the threshold.
func validArtifactFetcher() *stubProofFetcher {
	return &stubProofFetcher{
		artifacts: []VerifiedArtifact{{LeafIndex: 0, Nonce: 1, VectorB64: ""}},
	}
}

// runAbstainWorker drives a single work item through worker and returns the stats.
func runAbstainWorker(
	t *testing.T,
	v *OffChainValidator,
	fetcher proofFetcher,
) (dispatchedCount, failCount, abstainCount, pendingCount int) {
	t.Helper()

	workChan := make(chan participantWork, 4)
	workChan <- testWork()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pendingCount = 1
	var statsMu sync.Mutex

	v.worker(
		ctx,
		cancel,
		0,
		workChan,
		fetcher,
		1000,
		"sampling-hash",
		"start-hash",
		testModelPocParams(),
		1,
		nil,
		&statsMu,
		&dispatchedCount,
		&failCount,
		&abstainCount,
		&pendingCount,
	)

	return dispatchedCount, failCount, abstainCount, pendingCount
}

// TestValidateParticipantRetriesWithoutModelExecutor covers the case where proofs
// verify against the commit but the link lists no executor for the model yet.
func TestValidateParticipantRetriesWithoutModelExecutor(t *testing.T) {
	v := &OffChainValidator{
		link:        &stubLink{},
		callbackUrl: "http://callback",
	}

	work := testWork()
	nodeCounter := 0
	result := v.validateParticipant(
		context.Background(),
		0, &work, validArtifactFetcher(),
		&nodeCounter,
		1000, "sampling-hash", "start-hash",
		testModelPocParams(), 1,
		nil,
	)

	require.Equal(t, validateAbstainRetry, result)
	require.True(t, work.checksPassed, "validatee checks passed, so they must be marked done")
}

func TestWorkerAbstainsWithoutModelExecutor(t *testing.T) {
	recorder := &cosmosclient.MockCosmosMessageClient{}

	v := &OffChainValidator{
		recorder:    recorder,
		link:        &stubLink{},
		after:       instantAfter,
		callbackUrl: "http://callback",
		config: ValidationConfig{
			MaxRetries:   3,
			RetryBackoff: time.Millisecond,
		},
	}

	dispatchedCount, failCount, abstainCount, pendingCount := runAbstainWorker(
		t, v, validArtifactFetcher(),
	)

	require.Equal(t, 0, dispatchedCount)
	require.Equal(t, 0, failCount)
	require.Equal(t, 1, abstainCount)
	require.Equal(t, 0, pendingCount)
	recorder.AssertNotCalled(t, "SubmitPocValidationsV2", mock.Anything)
}

// TestWorkerReportsInvalidWhenProofsFailWithoutModelExecutor is the counterpart:
// proof verification needs no ML node, so a missing executor must not suppress
// the fraud vote.
func TestWorkerReportsInvalidWhenProofsFailWithoutModelExecutor(t *testing.T) {
	recorder := &cosmosclient.MockCosmosMessageClient{}
	recorder.On("SubmitPocValidationsV2", mock.MatchedBy(func(msg *types.MsgSubmitPocValidationsV2) bool {
		if msg.PocStageStartBlockHeight != 1000 || len(msg.Validations) != 1 {
			return false
		}
		validation := msg.Validations[0]
		return validation.ParticipantAddress == "cosmos1validatee" &&
			validation.ModelId == "test-model" &&
			validation.ValidatedWeight == -1
	})).Return(nil).Once()

	v := &OffChainValidator{
		recorder:    recorder,
		link:        &stubLink{},
		after:       instantAfter,
		callbackUrl: "http://callback",
		config: ValidationConfig{
			MaxRetries:   3,
			RetryBackoff: time.Millisecond,
		},
	}

	dispatchedCount, failCount, abstainCount, pendingCount := runAbstainWorker(
		t, v,
		&failingProofFetcher{err: ErrProofVerificationFailed},
	)

	require.Equal(t, 0, dispatchedCount)
	require.Equal(t, 1, failCount)
	require.Equal(t, 0, abstainCount)
	require.Equal(t, 0, pendingCount)
	recorder.AssertExpectations(t)
}

func TestWorkerAbstainsWhenMLNodeRequestFails(t *testing.T) {
	recorder := &cosmosclient.MockCosmosMessageClient{}

	v := &OffChainValidator{
		recorder:    recorder,
		link:        failingDispatchLink(),
		after:       instantAfter,
		callbackUrl: "http://callback",
		config: ValidationConfig{
			MaxRetries:   1,
			RetryBackoff: time.Millisecond,
		},
	}

	dispatchedCount, failCount, abstainCount, pendingCount := runAbstainWorker(
		t, v, validArtifactFetcher(),
	)

	require.Equal(t, 0, dispatchedCount)
	require.Equal(t, 0, failCount)
	require.Equal(t, 1, abstainCount)
	require.Equal(t, 0, pendingCount)
	recorder.AssertNotCalled(t, "SubmitPocValidationsV2", mock.Anything)
}

// TestValidateParticipantSkipsValidateeChecksOncePassed pins the sticky invariant.
// The proof fetcher would fail permanently if the checks ran again, so abstaining
// proves they did not.
func TestValidateParticipantSkipsValidateeChecksOncePassed(t *testing.T) {
	v := &OffChainValidator{
		link:        failingDispatchLink(),
		after:       instantAfter,
		callbackUrl: "http://callback",
	}

	work := testWork()
	work.checksPassed = true
	work.verified = []VerifiedArtifact{{LeafIndex: 0, Nonce: 1, VectorB64: ""}}

	nodeCounter := 0
	result := v.validateParticipant(
		context.Background(),
		0, &work, &failingProofFetcher{err: ErrProofVerificationFailed},
		&nodeCounter,
		1000, "sampling-hash", "start-hash",
		testModelPocParams(), 1,
		nil,
	)

	require.Equal(t, validateAbstainRetry, result)
}

// TestWorkerAbstainsOnLocalRequestFailure covers a broken keyring: we never reach
// the validatee, so retry exhaustion must abstain rather than vote -1.
func TestWorkerAbstainsOnLocalRequestFailure(t *testing.T) {
	recorder := &cosmosclient.MockCosmosMessageClient{}

	v := &OffChainValidator{
		recorder:    recorder,
		link:        linkWithExecutors("test-model", stubExecutor),
		callbackUrl: "http://callback",
		config: ValidationConfig{
			MaxRetries:   1,
			RetryBackoff: time.Millisecond,
		},
	}

	fetcher := &failingProofFetcher{
		err: fmt.Errorf("%w: failed to sign request: keyring locked", ErrLocalRequestFailure),
	}
	dispatchedCount, failCount, abstainCount, pendingCount := runAbstainWorker(
		t, v, fetcher,
	)

	require.Equal(t, 0, dispatchedCount)
	require.Equal(t, 0, failCount)
	require.Equal(t, 1, abstainCount)
	require.Equal(t, 0, pendingCount)
	recorder.AssertNotCalled(t, "SubmitPocValidationsV2", mock.Anything)
}

// TestWorkerAbstainsWhenWindowCloses covers a transient fetch error caused by the
// phase watcher cancelling mid-attempt: the validatee is not at fault, so the last
// attempt must abstain rather than vote -1.
func TestWorkerAbstainsWhenWindowCloses(t *testing.T) {
	recorder := &cosmosclient.MockCosmosMessageClient{}

	v := &OffChainValidator{
		recorder:    recorder,
		link:        linkWithExecutors("test-model", stubExecutor),
		callbackUrl: "http://callback",
		config: ValidationConfig{
			MaxRetries:   1, // no retries left, so the result settles immediately
			RetryBackoff: time.Millisecond,
		},
	}

	workChan := make(chan participantWork, 4)
	workChan <- testWork()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// The window closes while the fetch is in flight.
	fetcher := &cancellingProofFetcher{cancel: cancel, err: context.Canceled}

	pendingCount := 1
	var dispatchedCount, failCount, abstainCount int
	var statsMu sync.Mutex

	v.worker(
		ctx, cancel, 0, workChan, fetcher,
		1000, "sampling-hash", "start-hash",
		testModelPocParams(), 1, nil,
		&statsMu, &dispatchedCount, &failCount, &abstainCount, &pendingCount,
	)

	require.Equal(t, 0, failCount, "a cancelled window must not count as a validatee failure")
	require.Equal(t, 1, abstainCount)
	require.Equal(t, 0, pendingCount, "the item must still settle so the run can finish")
	recorder.AssertNotCalled(t, "SubmitPocValidationsV2", mock.Anything)
}

// TestValidateeChecksRunOnceAcrossDispatchRetries asserts that dispatch retries do
// not re-fetch proofs from a validatee that already passed.
func TestValidateeChecksRunOnceAcrossDispatchRetries(t *testing.T) {
	recorder := &cosmosclient.MockCosmosMessageClient{}

	v := &OffChainValidator{
		recorder:    recorder,
		link:        failingDispatchLink(),
		after:       instantAfter,
		callbackUrl: "http://callback",
		config: ValidationConfig{
			MaxRetries:   4,
			RetryBackoff: time.Millisecond,
		},
	}

	fetcher := validArtifactFetcher()
	_, failCount, abstainCount, pendingCount := runAbstainWorker(
		t, v, fetcher,
	)

	require.Equal(t, 1, fetcher.calls, "proofs must be fetched once, not once per dispatch attempt")
	require.Equal(t, 0, failCount)
	require.Equal(t, 1, abstainCount)
	require.Equal(t, 0, pendingCount)
	recorder.AssertNotCalled(t, "SubmitPocValidationsV2", mock.Anything)
}

// TestWorkerAbstainsOnEarlyGuardLocalFailure drives the enforce-mode early-share
// guard through worker: main proofs verify, but the inclusion fetch fails locally
// (broken keyring). That must settle as abstain with no -1 vote.
func TestWorkerAbstainsOnEarlyGuardLocalFailure(t *testing.T) {
	recorder := &cosmosclient.MockCosmosMessageClient{}

	finalRoot := []byte{0xaa}
	earlyRoot := []byte{0xee}
	art := VerifiedArtifact{LeafIndex: 0, Nonce: 1, VectorB64: "vec"}
	localErr := fmt.Errorf("%w: failed to sign request: keyring locked", ErrLocalRequestFailure)

	fetcher := &scriptedProofFetcher{
		byRoot: map[string]struct {
			arts []VerifiedArtifact
			err  error
		}{
			// Phase 1 main fetch uses the committed final root.
			string(finalRoot): {arts: []VerifiedArtifact{art}},
			// Early-guard inclusion fetch uses the early root and fails locally.
			string(earlyRoot): {err: localErr},
		},
		byNonce: map[string]struct {
			arts []VerifiedArtifact
			err  error
		}{},
	}

	guard := NewEarlyShareGuard(earlyshare.Config{
		Mode:                  earlyshare.ModeEnforce,
		RequireInclusionProof: true,
		InclusionSampleSize:   1,
	}, newFakeStore())
	require.NotNil(t, guard)

	work := testWork()
	work.rootHash = finalRoot

	gr := &guardRuntime{
		guard: guard,
		decisions: map[string]earlyDecision{
			earlyShareKey(work.address, work.modelId): {
				requireInclusion: true,
				earlyCount:       10,
				earlyRoot:        earlyRoot,
				finalCount:       work.count,
			},
		},
		stage:             1000,
		validatorPubKey:   "pub",
		samplingBlockHash: "sampling-hash",
	}

	v := &OffChainValidator{
		recorder:    recorder,
		link:        linkWithExecutors("test-model", stubExecutor),
		callbackUrl: "http://callback",
		pubKey:      "pub",
		config: ValidationConfig{
			MaxRetries:   1,
			RetryBackoff: time.Millisecond,
		},
	}

	workChan := make(chan participantWork, 4)
	workChan <- work

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var dispatchedCount, failCount, abstainCount int
	pendingCount := 1
	var statsMu sync.Mutex

	v.worker(
		ctx, cancel, 0, workChan, fetcher,
		1000, "sampling-hash", "start-hash",
		testModelPocParams(), 1, gr,
		&statsMu, &dispatchedCount, &failCount, &abstainCount, &pendingCount,
	)

	require.Equal(t, 0, dispatchedCount, "local early-guard failure must not reach ML dispatch")
	require.Equal(t, 0, failCount, "local early-guard failure must not vote -1")
	require.Equal(t, 1, abstainCount)
	require.Equal(t, 0, pendingCount)
	require.GreaterOrEqual(t, fetcher.calls, 2, "main proof fetch and early inclusion fetch must both run")
	recorder.AssertNotCalled(t, "SubmitPocValidationsV2", mock.Anything)
}
