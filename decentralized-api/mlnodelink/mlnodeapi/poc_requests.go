package mlnodeapi

import (
	"net/url"

	"github.com/productscience/inference/x/inference/types"
)

// DecodeSpherePoints is the decode snap codebook size. Packed steps are k ∈ [0, DecodeSpherePoints).
// Must match the plugin codebook (gonka_poc SPHERE_POINTS). Wire is still one byte.
const DecodeSpherePoints = 16

// PoCCallbackBase separates permanent DECODE callbacks from transitional PREFILL.
func PoCCallbackBase(base string, scheme types.PocScheme) string {
	if scheme == types.PocScheme_POC_SCHEME_DECODE {
		return base + "/v3/poc-batches"
	}
	return base + "/v2/poc-batches"
}

// PoCCallbackURL is the callback URL of a model's PoC batches; the model id is path-escaped twice, so a slash in it stays inside one path segment after a decode.
func PoCCallbackURL(base string, scheme types.PocScheme, modelID string) string {
	return PoCCallbackBase(base, scheme) + "/" + url.PathEscape(url.PathEscape(modelID))
}

// PoCParamsV2 contains model-specific parameters for PoC v2 generation/validation.
type PoCParamsV2 struct {
	Model  string `json:"model"`
	SeqLen int64  `json:"seq_len"`
	// Decode scheme and its step count; absent => prefill scheme, as before.
	Decode    bool  `json:"decode,omitempty"`
	MaxTokens int64 `json:"max_tokens,omitempty"`
	// k_dim is intentionally omitted - MLNode will use its default
}

// PoCParamsForScheme is the MLNode params for one frozen scheme block.
// seqLen and decodeSteps are copied from that block. Only Decode is set from the scheme.
func PoCParamsForScheme(model string, seqLen, decodeSteps int64, scheme types.PocScheme) PoCParamsV2 {
	return PoCParamsV2{
		Model:     model,
		SeqLen:    seqLen,
		MaxTokens: decodeSteps,
		Decode:    scheme == types.PocScheme_POC_SCHEME_DECODE,
	}
}

// PoCInitGenerateRequestV2 represents the request body for /api/v1/inference/pow/init/generate.
type PoCInitGenerateRequestV2 struct {
	BlockHash      string      `json:"block_hash"`
	BlockHeight    int64       `json:"block_height"`
	PublicKey      string      `json:"public_key"`
	NodeId         int         `json:"node_id"`
	NodeCount      int         `json:"node_count"`
	Params         PoCParamsV2 `json:"params"`
	URL            string      `json:"url,omitempty"`
	PocStrongerRng bool        `json:"poc_stronger_rng,omitempty"`
	// PocStrongerRng should be in PocParamsV2, but vllm code forbids extra fields in the params object, so for
	// backwards compatibility we put it at the top level.
	// batch_size is intentionally omitted - MLNode will use its default
}

// PoCGenerateRequestV2 represents the request body for /api/v1/inference/pow/generate.
// Used for both generation (nonces only) and validation (with validation.artifacts).
type PoCGenerateRequestV2 struct {
	BlockHash      string            `json:"block_hash"`
	BlockHeight    int64             `json:"block_height"`
	PublicKey      string            `json:"public_key"`
	NodeId         int               `json:"node_id"`
	NodeCount      int               `json:"node_count"`
	Nonces         []int64           `json:"nonces"`
	Params         PoCParamsV2       `json:"params"`
	Wait           bool              `json:"wait,omitempty"`
	URL            string            `json:"url,omitempty"`
	Validation     *ValidationV2     `json:"validation,omitempty"`
	StatTest       *StatTestParamsV2 `json:"stat_test,omitempty"`
	PocStrongerRng bool              `json:"poc_stronger_rng,omitempty"`
	// batch_size is intentionally omitted - MLNode will use its default
}

// ValidationV2 contains artifacts to validate for PoC v2.
type ValidationV2 struct {
	Artifacts []ArtifactV2 `json:"artifacts"`
}

// StatTestParamsV2 contains optional statistical test parameters for validation.
// The chain's p_value_threshold goes out as fraud_threshold, the name MLNode reads; under any other
// name MLNode drops it and tests at its own default of 0.01.
type StatTestParamsV2 struct {
	DistThreshold   float64 `json:"dist_threshold,omitempty"`
	PMismatch       float64 `json:"p_mismatch,omitempty"`
	PValueThreshold float64 `json:"fraud_threshold,omitempty"`
}

// Default stat test parameter values.
const (
	DefaultDistThreshold   = 0.4
	DefaultPMismatch       = 0.1
	DefaultPValueThreshold = 0.05
)

// DefaultStatTestParamsV2 returns the default statistical test parameters for PoC v2 validation.
func DefaultStatTestParamsV2() *StatTestParamsV2 {
	return &StatTestParamsV2{
		DistThreshold:   DefaultDistThreshold,
		PMismatch:       DefaultPMismatch,
		PValueThreshold: DefaultPValueThreshold,
	}
}

// StatTestParamsFromChain converts chain PoCStatTestParams to API StatTestParamsV2.
// Falls back to defaults for any nil or zero values.
func StatTestParamsFromChain(chainParams *types.PoCStatTestParams) *StatTestParamsV2 {
	result := DefaultStatTestParamsV2()
	if chainParams == nil {
		return result
	}
	if chainParams.DistThreshold != nil {
		result.DistThreshold = chainParams.DistThreshold.ToFloat()
	}
	if chainParams.PMismatch != nil {
		result.PMismatch = chainParams.PMismatch.ToFloat()
	}
	if chainParams.PValueThreshold != nil {
		result.PValueThreshold = chainParams.PValueThreshold.ToFloat()
	}
	return result
}

// PoCStatusResponseV2 represents the response from /api/v1/inference/pow/status.
type PoCStatusResponseV2 struct {
	Status   string            `json:"status"` // "IDLE", "GENERATING", "MIXED", "NO_BACKENDS"
	Backends []BackendStatusV2 `json:"backends,omitempty"`
}

// BackendStatusV2 represents the status of a single vLLM backend.
type BackendStatusV2 struct {
	Port   int    `json:"port"`
	Status string `json:"status"`
}

// PoCInitGenerateResponseV2 represents the response from /api/v1/inference/pow/init/generate.
type PoCInitGenerateResponseV2 struct {
	Status   string          `json:"status"`
	Backends int             `json:"backends,omitempty"`
	NGroups  int             `json:"n_groups,omitempty"`
	Results  []BackendResult `json:"results,omitempty"`
	Errors   []BackendError  `json:"errors,omitempty"`
}

// BackendResult represents a successful backend response.
type BackendResult struct {
	Port   int    `json:"port"`
	Status string `json:"status"`
}

// BackendError represents a failed backend response.
type BackendError struct {
	Port  int    `json:"port"`
	Error string `json:"error"`
}

// PoCGenerateResponseV2 represents the response from /api/v1/inference/pow/generate.
type PoCGenerateResponseV2 struct {
	Status    string `json:"status"` // "queued", "completed", etc.
	RequestId string `json:"request_id,omitempty"`
}

// PoCStopResponseV2 represents the response from /api/v1/inference/pow/stop.
type PoCStopResponseV2 struct {
	Status  string          `json:"status"`
	Results []BackendResult `json:"results,omitempty"`
	Errors  []BackendError  `json:"errors,omitempty"`
}
