//go:build devshard_test

package inference

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonvalidation "common/validation"

	devshardpkg "devshard"
	"devshard/observability"
)

type chainParamsFunc func() string

func (f chainParamsFunc) LogprobsMode() string { return f() }

const unlikelyEndChunk = `data: {"choices":[{"index":0,"delta":{},"logprobs":{"content":[{"token":"2","logprob":-40,"top_logprobs":[{"token":"500","logprob":0},{"token":"2","logprob":-40}]}]},"finish_reason":"stop"}]}`

func endValidator(t *testing.T, mode EndValidationMode, replayed string, mlCalls *int) (*Validator, devshardpkg.ValidateRequest) {
	t.Helper()
	stored, err := json.Marshal(map[string][]string{"events": {scoredChunk, scoredChunk, endedChunk("stop"), endUsage, doneLine}})
	require.NoError(t, err)
	fetch := func(context.Context, devshardpkg.ValidateRequest, string, uint64) ([]byte, []byte, error) {
		return []byte(`{"messages":[{"role":"user","content":"hi"}],"max_tokens":16}`), stored, nil
	}
	executeML := func(context.Context, string, string, []byte) (*http.Response, error) {
		*mlCalls++
		body := sseBody(replayed, replayed, unlikelyEndChunk, endUsage, doneLine)
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
	}
	v := newFaultTestValidator(10, true, fetch, executeML, nil)
	v.chainParams = chainParamsFunc(func() string { return "processed_logprobs" })
	v.endMode = mode
	req := faultReq(10)
	req.Model = t.Name()
	req.InputTokens = 12
	req.OutputTokens = 2
	return v, req
}

func endCounts(t *testing.T, model string) map[string]float64 {
	t.Helper()
	families, err := observability.Registry().Gather()
	require.NoError(t, err)
	counts := map[string]float64{}
	for _, family := range families {
		if family.GetName() != "devshard_validation_end_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			if labels["model"] == model {
				counts[labels["verdict"]+"/"+labels["cause"]] = metric.GetCounter().GetValue()
			}
		}
	}
	return counts
}

func countDelta(before, after map[string]float64) map[string]float64 {
	delta := map[string]float64{}
	for key, value := range after {
		if value != before[key] {
			delta[key] = value - before[key]
		}
	}
	return delta
}

// Test flow:
// 1. The executor stored two tokens ending in "stop", and the replay appends an end token it finds very unlikely.
// 2. Validate in shadow mode and in off mode, and once with a replay that disagrees with the stored tokens' logprobs.
// 3. Assert the vote follows the logprob comparison alone and the ML node is called once.
// 4. Assert false_end is counted only for a passing answer in shadow mode.
func TestValidator_Validate_EndCheckIsLogOnly(t *testing.T) {
	disagreeing := strings.ReplaceAll(scoredChunk, "-0.25", "-6")
	for _, tc := range []struct {
		name     string
		mode     EndValidationMode
		replayed string
		valid    bool
		counted  map[string]float64
	}{
		{name: "shadow counts a false end and still votes valid", mode: EndValidationShadow, replayed: scoredChunk, valid: true, counted: map[string]float64{"false_end/": 1}},
		{name: "off counts nothing", mode: EndValidationOff, replayed: scoredChunk, valid: true, counted: map[string]float64{}},
		{name: "failing answer is not judged", mode: EndValidationShadow, replayed: disagreeing, counted: map[string]float64{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mlCalls := 0
			v, req := endValidator(t, tc.mode, tc.replayed, &mlCalls)
			before := endCounts(t, req.Model)

			result, err := v.Validate(context.Background(), req)

			require.NoError(t, err)
			require.NotNil(t, result)
			assert.Equal(t, tc.valid, result.Valid, "reason: %s", result.Reason)
			assert.Equal(t, 1, mlCalls)
			assert.Equal(t, tc.counted, countDelta(before, endCounts(t, req.Model)))
		})
	}
}

// Test flow:
// 1. The chain's logprobs mode changes from processed to raw while the validator's ML node is replaying.
// 2. Assert the ending is judged in the mode the replay was made with, so false_end is counted.
func TestValidator_Validate_EndCheckUsesTheModeOfTheReplay(t *testing.T) {
	mlCalls := 0
	v, req := endValidator(t, EndValidationShadow, scoredChunk, &mlCalls)
	mode, reads := "processed_logprobs", 0
	v.chainParams = chainParamsFunc(func() string {
		reads++
		return mode
	})
	replay := v.executeML
	v.executeML = func(ctx context.Context, model, escrowID string, body []byte) (*http.Response, error) {
		mode = "raw_logprobs"
		return replay(ctx, model, escrowID, body)
	}
	before := endCounts(t, req.Model)

	result, err := v.Validate(context.Background(), req)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, map[string]float64{"false_end/": 1}, countDelta(before, endCounts(t, req.Model)))
	assert.Equal(t, 1, reads, "one logprobs mode read per Validate")
}

func TestNewValidatorKeepsTheEndValidationMode(t *testing.T) {
	for _, mode := range []EndValidationMode{EndValidationShadow, EndValidationOff} {
		require.Equal(t, mode, NewValidator(nil, nil, nil, nil, "v1", nil, nil, nil, true, mode).endMode)
	}
}

// Test flow:
// 1. Replace the judge with one that panics, and validate a passing answer in shadow mode.
// 2. Assert the vote stays valid and the ending is counted as unjudged with cause "panic".
func TestValidator_Validate_PanickingEndJudgeKeepsTheVerdict(t *testing.T) {
	mlCalls := 0
	v, req := endValidator(t, EndValidationShadow, scoredChunk, &mlCalls)
	v.judgeEnd = func(string, []byte, []byte, []byte, string) (commonvalidation.EndVerdict, commonvalidation.EndSignals) {
		panic("boom")
	}
	before := endCounts(t, req.Model)

	result, err := v.Validate(context.Background(), req)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.True(t, result.Valid, "reason: %s", result.Reason)
	assert.Equal(t, map[string]float64{"unjudged/panic": 1}, countDelta(before, endCounts(t, req.Model)))
}

// Test flow:
// 1. Parse an empty value, "off", "shadow", "vote" and other spellings.
// 2. Assert empty means shadow, the two known modes are kept, and anything else is an error.
func TestParseEndValidationMode(t *testing.T) {
	for _, tc := range []struct {
		value   string
		want    EndValidationMode
		wantErr bool
	}{
		{value: "", want: EndValidationShadow},
		{value: "shadow", want: EndValidationShadow},
		{value: "off", want: EndValidationOff},
		{value: "vote", wantErr: true},
		{value: "OFF", wantErr: true},
		{value: "false", wantErr: true},
	} {
		t.Run(tc.value, func(t *testing.T) {
			got, err := ParseEndValidationMode(tc.value)
			if tc.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}
