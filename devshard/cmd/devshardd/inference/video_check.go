package inference

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"connectrpc.com/connect"
	"github.com/productscience/inference/x/inference/types"

	devshardpkg "devshard"
	"devshard/cmd/devshardd/video"
	"devshard/logging"
	"devshard/observability"
	"devshard/transport"
	"devshard/transport/rpcpb"
)

// videoCheckTime counts from the start of Validate and stays below the 32 minutes of a validation lease.
const videoCheckTime = 30 * time.Minute

// VideoChecks is what the validator needs to check videos. Randomness is this host's own value for an inference. Without IsInvalidVoted a video that fails its check is only logged.
type VideoChecks struct {
	Checker        *video.Checker
	Randomness     func(escrowID string, inferenceID uint64) ([]byte, error)
	IsInvalidVoted bool
}

// UseVideoChecks lets the validator check videos. Without it a video's token claim is all it judges.
func (v *Validator) UseVideoChecks(checks VideoChecks) {
	v.videoChecks = checks
}

// validateVideo judges a video by its claim and, on this host's own ML node, by one of its steps.
func (v *Validator) validateVideo(ctx context.Context, req devshardpkg.ValidateRequest, inferenceID string, promptPayload, responsePayload []byte) (*devshardpkg.ValidateResult, error) {
	if err := video.CheckClaim(promptPayload, responsePayload, req.InputTokens, req.OutputTokens); err != nil {
		logging.Warn("a finish claims what its video does not cost",
			types.Validation, "inference_id", inferenceID, "executor", req.ExecutorAddress, "error", truncateCause(err.Error()))
		// A plain skip, because a permanent hold would suppress a later sampled validation, which does vote on the claim.
		if req.Requested {
			return nil, fmt.Errorf("%w: a requested check does not judge a video", devshardpkg.ErrValidationSkipped)
		}
		return &devshardpkg.ValidateResult{Reason: falseVideoClaimReason}, nil
	}
	if v.videoChecks.Checker == nil {
		return nil, fmt.Errorf("%w: this host checks no videos", devshardpkg.ErrValidationNotComparable)
	}
	randomness, err := v.videoChecks.Randomness(req.EscrowID, req.InferenceID)
	if err != nil {
		return nil, fmt.Errorf("find the random value of a video's check: %w", err)
	}
	verdict, err := v.videoChecks.Checker.Check(ctx, video.CheckTask{
		Model: req.Model, Prompt: promptPayload, Response: responsePayload,
		Randomness: randomness, Ask: v.askExecutor(req),
	}, func(ctx context.Context, run func(string) (*http.Response, error)) (*http.Response, error) {
		return v.engine.doWithLockedNode(ctx, observability.PathValidate, req.Model, req.EscrowID, run)
	})
	switch {
	case errors.Is(err, video.ErrCheckRunning):
		return nil, fmt.Errorf("%w: %w", devshardpkg.ErrValidationDeferred, err)
	case errors.Is(err, video.ErrCannotCheck):
		return nil, fmt.Errorf("%w: %w", devshardpkg.ErrValidationNotComparable, err)
	case err != nil:
		return nil, fmt.Errorf("check a video: %w", err)
	case !verdict.IsValid && !v.videoChecks.IsInvalidVoted:
		logging.Warn("a video failed its check, and no vote follows",
			append([]any{types.Validation, "inference_id", inferenceID, "executor", req.ExecutorAddress, "model", req.Model}, verdict.Details...)...)
		return nil, fmt.Errorf("%w: a failed check of a video is only logged", devshardpkg.ErrValidationNotComparable)
	case !verdict.IsValid:
		return &devshardpkg.ValidateResult{Reason: falseVideoReason, Details: verdict.Details}, nil
	default:
		return &devshardpkg.ValidateResult{Valid: true, Details: verdict.Details}, nil
	}
}

// askExecutor reaches the executor at its address on the chain, over the signed connection its payloads come through.
func (v *Validator) askExecutor(req devshardpkg.ValidateRequest) video.ExecutorStep {
	return func(ctx context.Context, randomness, answerHash []byte, write func(piece []byte) error) error {
		executor, err := v.bridge.GetHostInfo(req.ExecutorAddress)
		if err != nil {
			return fmt.Errorf("get executor info: %w", err)
		}
		rpc := v.payloadRPC(executor.URL, req.ExecutorAddress, req.EscrowID)
		if rpc == nil {
			return errors.New("no connection to the executor")
		}
		err = rpc.OpenVideo(ctx, &rpcpb.OpenVideoRequest{InferenceId: req.InferenceID, Randomness: randomness, AnswerHash: answerHash}, write)
		if isExecutorNotReady(err) {
			return fmt.Errorf("%w: %w", video.ErrTryAgain, err)
		}
		return err
	}
}

func isExecutorNotReady(err error) bool {
	if transport.IsRetryableNonInference(err) || errors.Is(err, transport.ErrPeerNotReady) {
		return true
	}
	code := connect.CodeOf(err)
	return code == connect.CodeFailedPrecondition || code == connect.CodeUnauthenticated
}
