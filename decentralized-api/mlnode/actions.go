package mlnode

import (
	"context"
	"errors"
	"fmt"
	"time"

	"common/logging"
	"decentralized-api/mlnode/client"
	"github.com/productscience/inference/x/inference/types"
)

// The PoC statuses a node reports; pocStatusUnknown is the status of a node that is not running vLLM or has not reported one, and defaultRevision is the commit of a deployment that loads the model's default revision.
const (
	pocStatusGenerating = "GENERATING"
	pocStatusValidating = "VALIDATING"
	pocStatusMixed      = "MIXED"
	pocStatusIdle       = "IDLE"
	pocStatusUnknown    = ""
	defaultRevision     = ""
)

// pocStatusNeedsStop reports whether the ML node's aggregate PoC status means generation or validation work is running.
func pocStatusNeedsStop(status string) bool {
	return status == pocStatusGenerating || status == pocStatusValidating || status == pocStatusMixed
}

// runAction executes one action against the ML node, each call under its own deadline.
// It returns the progress after the action; on error the progress is unchanged.
// beforeStop is called once, right before a redeploy takes vLLM down.
func runAction(ctx context.Context, node NodeID, api *client.Client, kind ActionKind, desired Desired, progress nodeProgress, beforeStop func()) (nodeProgress, error) {
	switch kind {
	case ActionStop:
		if err := callWithin(ctx, stopTimeout, api.Stop); err != nil {
			return progress, fmt.Errorf("stop: %w", err)
		}
		return nodeProgress{}, nil
	case ActionInferenceUp:
		return redeploy(ctx, node, api, desired.Deployment, progress, true, beforeStop)
	case ActionRestart:
		return redeploy(ctx, node, api, desired.Deployment, progress, false, beforeStop)
	case ActionKeepInference:
		return keepInference(ctx, node, api, progress), nil
	case ActionPoCStart:
		return startPoC(ctx, api, desired, progress)
	case ActionPoCStop:
		return stopPoC(ctx, api, desired, progress)
	default:
		return progress, nil
	}
}

func callWithin(ctx context.Context, timeout time.Duration, call func(context.Context) error) error {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return call(callCtx)
}

// errDeploymentDeferred is the cause of a redeploy that waits for the model to be downloaded while the running deployment keeps serving.
var errDeploymentDeferred = errors.New("deployment deferred until the model is downloaded")

// errStop marks a redeploy that failed at its stop, so no inference up was sent.
var errStop = errors.New("stop")

// redeploy stops vLLM and brings it up with the deployment.
// With keepServing, a vLLM that still answers is left running until the deployment's model is downloaded.
func redeploy(ctx context.Context, node NodeID, api *client.Client, deployment Deployment, progress nodeProgress, keepServing bool, beforeStop func()) (nodeProgress, error) {
	if keepServing && callWithin(ctx, modelCheckTimeout, api.ServingHealth) == nil {
		if err := ensureModelDownloaded(ctx, node, api, deployment); err != nil {
			return progress, err
		}
	}
	beforeStop()
	if err := callWithin(ctx, stopTimeout, api.Stop); err != nil {
		return progress, fmt.Errorf("%w: %w", errStop, err)
	}
	up := func(callCtx context.Context) error { return api.InferenceUp(callCtx, deployment) }
	if err := callWithin(ctx, inferenceUpTimeout, up); err != nil {
		return progress, fmt.Errorf("inference up: %w", err)
	}
	return nodeProgress{DeployedFingerprint: deployment.Fingerprint}, nil
}

// ensureModelDownloaded defers a redeploy of a serving node until the target model is in the ML node's cache, and starts the download when it is missing.
// An ML node without the model endpoints does not defer.
func ensureModelDownloaded(ctx context.Context, node NodeID, api *client.Client, deployment Deployment) error {
	var commit *string
	if deployment.LoadCommit != defaultRevision {
		commit = &deployment.LoadCommit
	}
	target := client.Model{HfRepo: deployment.LoadModel, HfCommit: commit}
	callCtx, cancel := context.WithTimeout(ctx, modelCheckTimeout)
	defer cancel()
	status, err := api.CheckModelStatus(callCtx, target)
	switch {
	case errors.Is(err, client.ErrNotImplemented):
		return nil
	case err != nil && ctx.Err() != nil:
		return fmt.Errorf("check model status: %w", err)
	case err != nil:
		return fmt.Errorf("%w: check model status: %v", errDeploymentDeferred, err)
	case status.Status == client.ModelStatusDownloaded:
		return nil
	case status.Status != client.ModelStatusDownloading:
		downloadCtx, cancelDownload := context.WithTimeout(ctx, modelCheckTimeout)
		defer cancelDownload()
		if _, err := api.DownloadModel(downloadCtx, target); err != nil {
			logging.Warn("Model download did not start", types.Nodes, "node_id", node, "model", deployment.LoadModel, "error", err)
		}
	}
	return fmt.Errorf("%w: model %s is %s", errDeploymentDeferred, deployment.LoadModel, status.Status)
}

// keepInference stops a PoC that is still running; a failure is not an error because vLLM already serves.
func keepInference(ctx context.Context, node NodeID, api *client.Client, progress nodeProgress) nodeProgress {
	callCtx, cancel := context.WithTimeout(ctx, pocCommandTimeout)
	defer cancel()
	status, err := api.PoCStatus(callCtx)
	if err == nil && pocStatusNeedsStop(status.Status) {
		_, err = api.PoCStop(callCtx)
	}
	if err != nil {
		logging.Warn("Keeping inference: PoC check or stop failed", types.Nodes, "node_id", node, "error", err)
	}
	progress.PoCStartedStage = unknownStage
	return progress
}

// startPoC follows the rules for an already running PoC: the same or unknown stage is kept, an older one is stopped first.
func startPoC(ctx context.Context, api *client.Client, desired Desired, progress nodeProgress) (nodeProgress, error) {
	start := desired.PoC
	callCtx, cancel := context.WithTimeout(ctx, pocCommandTimeout)
	defer cancel()

	sameStage := startedSameStage(desired, progress)
	status, err := api.PoCStatus(callCtx)
	if err == nil {
		if status.Status == pocStatusGenerating && sameStage {
			progress.PoCStartedStage = desired.Stage
			return progress, nil
		}
		if pocStatusNeedsStop(status.Status) && (status.Status != pocStatusMixed || !sameStage) {
			if err := stopSomeBackends(callCtx, api); err != nil {
				return progress, err
			}
		}
	}

	result, err := api.PoCInit(callCtx, pocInitRequest(start))
	if err != nil {
		return progress, fmt.Errorf("poc init: %w", err)
	}
	if len(result.Errors) > 0 && len(result.Results) == 0 {
		return progress, fmt.Errorf("poc init: all backends failed: %s", result.Errors[0].Error)
	}
	progress.PoCStartedStage = desired.Stage
	progress.PoCStoppedStage = 0
	return progress, nil
}

func pocInitRequest(start *PoCStart) client.PoCInitGenerateRequestV2 {
	return client.PoCInitGenerateRequestV2{
		BlockHash:      start.BlockHash,
		BlockHeight:    start.BlockHeight,
		PublicKey:      start.PublicKey,
		NodeId:         int(start.NodeNum),
		NodeCount:      start.TotalNodes,
		Params:         client.PoCParamsForScheme(start.Model, start.SeqLen, start.DecodeSteps, start.Scheme),
		URL:            start.CallbackURL,
		PocStrongerRng: start.StrongerRng,
	}
}

// stopPoC stops PoC work. A wind-down needs every backend stopped; validation accepts a partial stop. Validation first reads the PoC status: a node already VALIDATING or IDLE is left alone, because a stop would abort validation that is running on the ML node after an endpoint change or a restart of this link, and the stage is recorded as stopped without a call.
func stopPoC(ctx context.Context, api *client.Client, desired Desired, progress nodeProgress) (nodeProgress, error) {
	if desired.Mode == ModePoCValidate && validationAlreadyRunning(ctx, api) {
		progress.PoCStoppedStage = desired.Stage
		return progress, nil
	}
	callCtx, cancel := context.WithTimeout(ctx, pocCommandTimeout)
	defer cancel()
	stop := stopSomeBackends
	if desired.Mode == ModePoCGenerate {
		stop = stopEveryBackend
	}
	if err := stop(callCtx, api); err != nil {
		return progress, err
	}
	if desired.Mode == ModePoCValidate {
		progress.PoCStoppedStage = desired.Stage
	}
	return progress, nil
}

// validationAlreadyRunning reports whether the ML node says it is validating or idle, under its own deadline so a slow answer does not shorten the stop that follows; a failed read counts as no.
func validationAlreadyRunning(ctx context.Context, api *client.Client) bool {
	statusCtx, cancel := context.WithTimeout(ctx, pocCommandTimeout)
	defer cancel()
	status, err := api.PoCStatus(statusCtx)
	return err == nil && (status.Status == pocStatusValidating || status.Status == pocStatusIdle)
}

// stopEveryBackend fails when any backend fails to stop.
func stopEveryBackend(ctx context.Context, api *client.Client) error {
	result, err := api.PoCStop(ctx)
	if err != nil {
		return fmt.Errorf("poc stop: %w", err)
	}
	if len(result.Errors) > 0 {
		return fmt.Errorf("poc stop: backend errors: %s", result.Errors[0].Error)
	}
	return nil
}

// stopSomeBackends fails only when no backend stopped.
func stopSomeBackends(ctx context.Context, api *client.Client) error {
	result, err := api.PoCStop(ctx)
	if err != nil {
		return fmt.Errorf("poc stop: %w", err)
	}
	if len(result.Errors) > 0 && len(result.Results) == 0 {
		return fmt.Errorf("poc stop: backend errors: %s", result.Errors[0].Error)
	}
	return nil
}
