package inference

import (
	"context"
	"errors"
	"fmt"
	"time"

	"common/completionapi"
	devshardpkg "devshard"
	"devshard/observability"
	"devshard/transport"
)

// requestedCheckRefetchDelay is how long a requested check waits before it asks an unavailable executor once more. It outlasts a restart of the executor's process and takes a small part of the half seal grace, 30 minutes by default, that the host leaves for the check and the vote.
const requestedCheckRefetchDelay = 2 * time.Minute

// fetchPayloadsWithRequestedRetry fetches the payloads, and for a requested check fetches once more when the executor was unavailable: whoever asks also picks the moment, so one missed fetch is no evidence. A sampled validation is not retried.
func (v *Validator) fetchPayloadsWithRequestedRetry(ctx context.Context, req devshardpkg.ValidateRequest, inferenceID string, epochID uint64) ([]byte, []byte, error) {
	promptPayload, responsePayload, err := v.fetchPayloadsFor(ctx, req, inferenceID, epochID)
	if !req.Requested || !errors.Is(err, errExecutorUnavailable) {
		return promptPayload, responsePayload, err
	}
	observability.Log(ctx, observability.LevelWarn, "requested check: executor unavailable; retrying once",
		observability.StageValidationStarted, observability.WhereRuntimeValidate, req.EscrowID, observability.ReasonPayloadFetchErr, err,
		"inference_id", req.InferenceID,
		"executor_address", req.ExecutorAddress,
		"wait", requestedCheckRefetchDelay.String())
	waitCtx, stop := transport.WithPayloadFetchCancel(ctx)
	waitErr := sleepPayloadFetch(waitCtx, requestedCheckRefetchDelay)
	stop()
	if waitErr != nil {
		return nil, nil, fmt.Errorf("requested check retry wait: %w", waitErr)
	}
	return v.fetchPayloadsFor(ctx, req, inferenceID, epochID)
}

// isUnpaidError reports an answer that is an error and claims no tokens. It has no recorded tokens to replay, and whoever asks for the check also picked the prompt that caused it, so only a sampled validation judges it.
func isUnpaidError(req devshardpkg.ValidateRequest, responsePayload []byte) bool {
	return req.InputTokens == 0 && req.OutputTokens == 0 && completionapi.IsErrorAnswer(responsePayload)
}
