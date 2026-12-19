package mlnodelink

import (
	"context"
	"fmt"
	"time"

	"common/logging"
	"decentralized-api/mlnodeclient"
	"decentralized-api/mlnodelink/mlnodeapi"
	"github.com/productscience/inference/x/inference/types"
)

const (
	pocStatusGenerating = "GENERATING"
	pocStatusValidating = "VALIDATING"
	pocStatusMixed      = "MIXED"
	pocStatusIdle       = "IDLE"
	// pocStatusUnknown is the PoC status of a node that is not running vLLM or has not reported one.
	pocStatusUnknown = ""
)

// pocStatusNeedsStop reports whether the ML node's aggregate PoC status means generation or validation work is running.
func pocStatusNeedsStop(status string) bool {
	return status == pocStatusGenerating || status == pocStatusValidating || status == pocStatusMixed
}

// runAction executes one action against the ML node, each call under its own deadline.
// It returns the progress after the action; on error the progress is unchanged.
func runAction(ctx context.Context, node NodeID, client *mlnodeapi.Client, kind ActionKind, desired Desired, progress nodeProgress) (nodeProgress, error) {
	switch kind {
	case ActionStop:
		if err := callWithin(ctx, stopTimeout, client.Stop); err != nil {
			return progress, fmt.Errorf("stop: %w", err)
		}
		return nodeProgress{}, nil
	case ActionInferenceUp, ActionRestart:
		return redeploy(ctx, client, desired.Deployment, progress)
	case ActionKeepInference:
		return keepInference(ctx, node, client, progress), nil
	case ActionPoCStart:
		return startPoC(ctx, client, desired, progress)
	case ActionPoCStop:
		return stopPoC(ctx, client, desired, progress)
	default:
		return progress, nil
	}
}

func callWithin(ctx context.Context, timeout time.Duration, call func(context.Context) error) error {
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return call(callCtx)
}

func redeploy(ctx context.Context, client *mlnodeapi.Client, deployment Deployment, progress nodeProgress) (nodeProgress, error) {
	if err := callWithin(ctx, stopTimeout, client.Stop); err != nil {
		return progress, fmt.Errorf("stop: %w", err)
	}
	up := func(callCtx context.Context) error { return client.InferenceUp(callCtx, deployment) }
	if err := callWithin(ctx, inferenceUpTimeout, up); err != nil {
		return progress, fmt.Errorf("inference up: %w", err)
	}
	return nodeProgress{DeployedFingerprint: deployment.Fingerprint}, nil
}

// keepInference stops a PoC that is still running; a failure is not an error because vLLM already serves.
func keepInference(ctx context.Context, node NodeID, client *mlnodeapi.Client, progress nodeProgress) nodeProgress {
	callCtx, cancel := context.WithTimeout(ctx, pocCommandTimeout)
	defer cancel()
	status, err := client.PoCStatus(callCtx)
	if err == nil && pocStatusNeedsStop(status.Status) {
		_, err = client.PoCStop(callCtx)
	}
	if err != nil {
		logging.Warn("Keeping inference: PoC check or stop failed", types.Nodes, "node_id", node, "error", err)
	}
	progress.PoCStartedStage = unknownStage
	return progress
}

// startPoC follows the rules for an already running PoC: the same or unknown stage is kept, an older one is stopped first.
func startPoC(ctx context.Context, client *mlnodeapi.Client, desired Desired, progress nodeProgress) (nodeProgress, error) {
	start := desired.PoC
	callCtx, cancel := context.WithTimeout(ctx, pocCommandTimeout)
	defer cancel()

	sameStage := startedSameStage(desired, progress)
	status, err := client.PoCStatus(callCtx)
	if err == nil {
		if status.Status == pocStatusGenerating && sameStage {
			progress.PoCStartedStage = desired.Stage
			return progress, nil
		}
		if pocStatusNeedsStop(status.Status) && (status.Status != pocStatusMixed || !sameStage) {
			if err := stopSomeBackends(callCtx, client); err != nil {
				return progress, err
			}
		}
	}

	result, err := client.PoCInit(callCtx, pocInitRequest(start))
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

func pocInitRequest(start *PoCStart) mlnodeapi.PoCInitRequest {
	return mlnodeapi.PoCInitRequest{
		BlockHash:      start.BlockHash,
		BlockHeight:    start.BlockHeight,
		PublicKey:      start.PublicKey,
		NodeId:         int(start.NodeNum),
		NodeCount:      start.TotalNodes,
		Params:         mlnodeclient.PoCParamsForScheme(start.Model, start.SeqLen, start.DecodeSteps, start.Scheme),
		URL:            start.CallbackURL,
		PocStrongerRng: start.StrongerRng,
	}
}

// stopPoC stops PoC work. A wind-down needs every backend stopped; validation accepts a partial stop.
func stopPoC(ctx context.Context, client *mlnodeapi.Client, desired Desired, progress nodeProgress) (nodeProgress, error) {
	callCtx, cancel := context.WithTimeout(ctx, pocCommandTimeout)
	defer cancel()
	stop := stopSomeBackends
	if desired.Mode == ModePoCGenerate {
		stop = stopEveryBackend
	}
	if err := stop(callCtx, client); err != nil {
		return progress, err
	}
	if desired.Mode == ModePoCValidate {
		progress.PoCStoppedStage = desired.Stage
	}
	return progress, nil
}

// stopEveryBackend fails when any backend fails to stop.
func stopEveryBackend(ctx context.Context, client *mlnodeapi.Client) error {
	result, err := client.PoCStop(ctx)
	if err != nil {
		return fmt.Errorf("poc stop: %w", err)
	}
	if len(result.Errors) > 0 {
		return fmt.Errorf("poc stop: backend errors: %s", result.Errors[0].Error)
	}
	return nil
}

// stopSomeBackends fails only when no backend stopped.
func stopSomeBackends(ctx context.Context, client *mlnodeapi.Client) error {
	result, err := client.PoCStop(ctx)
	if err != nil {
		return fmt.Errorf("poc stop: %w", err)
	}
	if len(result.Errors) > 0 && len(result.Results) == 0 {
		return fmt.Errorf("poc stop: backend errors: %s", result.Errors[0].Error)
	}
	return nil
}
