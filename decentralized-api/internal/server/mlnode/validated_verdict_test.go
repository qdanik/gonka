package mlnode

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"decentralized-api/cosmosclient"
	"decentralized-api/mlnodelink/mlnodeapi"

	"github.com/productscience/inference/x/inference/types"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const verdictValidateePublicKey = "02b463f7f42e5f4f1d2d0bb1c4b9f8d2c3b1a09c72fbc5d0b8d4c53b37f6f2a540"

type recordedVerdict struct {
	model   string
	verdict mlnodeapi.ValidatedResultV2
}

type fakeVerdictRecorder struct {
	verdicts []recordedVerdict
}

func (f *fakeVerdictRecorder) RecordVerdict(model string, verdict mlnodeapi.ValidatedResultV2) {
	f.verdicts = append(f.verdicts, recordedVerdict{model: model, verdict: verdict})
}

// Test flow:
// 1. Post a validated callback to a server with a verdict recorder, for each case in the table.
// 2. Assert the recorder saw the model and the verdict of every callback that has a readable body and model, whatever the server answered.
// 3. Assert it saw nothing for a body that does not decode and for a model id that does not decode.
func TestValidatedCallbackRecordsTheVerdictBeforeAnyOtherCheck(t *testing.T) {
	validBody := map[string]any{
		"block_hash": "abc", "block_height": 100, "public_key": verdictValidateePublicKey, "node_id": 1,
		"n_total": 5, "n_mismatch": 0, "mismatch_nonces": []int{}, "p_value": 1.0, "fraud_detected": false,
	}
	abstainingBody := map[string]any{
		"block_hash": "abc", "block_height": 100, "public_key": verdictValidateePublicKey, "node_id": 1,
		"n_total": 5, "n_nan_steps": 2, "mismatch_nonces": []int{}, "p_value": 1.0,
	}
	tests := []struct {
		name       string
		phase      types.EpochPhase
		path       string
		rawPath    string
		body       any
		wantStatus int
		wantRecord bool
	}{
		{name: "accepted", phase: types.PoCValidatePhase, path: "/v2/poc-batches/model-a/validated", body: validBody, wantStatus: http.StatusOK, wantRecord: true},
		{name: "rejected for the phase", phase: types.PoCGeneratePhase, path: "/v2/poc-batches/model-a/validated", body: validBody, wantStatus: http.StatusServiceUnavailable, wantRecord: true},
		{name: "scheme mismatch", phase: types.PoCValidatePhase, path: "/v3/poc-batches/model-a/validated", body: validBody, wantStatus: http.StatusBadRequest, wantRecord: true},
		{name: "abstaining", phase: types.PoCValidatePhase, path: "/v2/poc-batches/model-a/validated", body: abstainingBody, wantStatus: http.StatusOK, wantRecord: true},
		{name: "bad body", phase: types.PoCValidatePhase, path: "/v2/poc-batches/model-a/validated", body: "not json", wantStatus: http.StatusBadRequest},
		{name: "bad model id", phase: types.PoCValidatePhase, path: "/v2/poc-batches/placeholder/validated", rawPath: "/v2/poc-batches/%zz/validated", body: validBody, wantStatus: http.StatusBadRequest},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			recorder := &cosmosclient.MockCosmosMessageClient{}
			recorder.On("SubmitPocValidationsV2", mock.Anything).Return(nil).Maybe()
			verdicts := &fakeVerdictRecorder{}
			server := NewServer(recorder, newMLNodeTestBroker(t, tc.phase, testModelA), WithVerdictRecorder(verdicts))

			payload, err := json.Marshal(tc.body)
			require.NoError(t, err)
			req := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewReader(payload))
			req.Header.Set("Content-Type", "application/json")
			if tc.rawPath != "" {
				req.URL.RawPath = tc.rawPath
			}
			rec := httptest.NewRecorder()
			server.e.ServeHTTP(rec, req)

			require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
			if !tc.wantRecord {
				require.Empty(t, verdicts.verdicts)
				return
			}
			require.Len(t, verdicts.verdicts, 1)
			require.Equal(t, testModelA, verdicts.verdicts[0].model)
			require.Equal(t, 100, int(verdicts.verdicts[0].verdict.BlockHeight))
			require.Equal(t, verdictValidateePublicKey, verdicts.verdicts[0].verdict.PublicKey)
			require.Equal(t, 1, verdicts.verdicts[0].verdict.NodeId)
		})
	}
}
