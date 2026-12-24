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

// A failed try to open a video counts against its executor only in the last lastTriesTime before the deadline, which leaves room for one more try and for the vote to reach a diff. nextTryPause is the wait between tries.
const (
	lastTriesTime = 20 * time.Minute
	nextTryPause  = 5 * time.Minute
)

// VideoChecks is what the validator needs to check videos. Randomness is this host's own value for an inference. OpenDeadline is until when its executor may lose a vote for not opening it. Without IsInvalidVoted a video that fails its check is only logged.
type VideoChecks struct {
	Checker        *video.Checker
	Randomness     func(escrowID string, inferenceID uint64) ([]byte, error)
	OpenDeadline   func(escrowID string, inferenceID uint64) (time.Time, error)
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
		return &devshardpkg.ValidateResult{Reason: falseVideoClaimReason}, nil
	}
	if v.videoChecks.Checker == nil {
		return nil, fmt.Errorf("%w: this host checks no videos", devshardpkg.ErrValidationNotComparable)
	}
	randomness, err := v.videoChecks.Randomness(req.EscrowID, req.InferenceID)
	if err != nil {
		return nil, fmt.Errorf("find the random value of a video's check: %w", err)
	}
	ask, err := v.executorStep(req)
	if err != nil {
		return nil, fmt.Errorf("reach the executor of a video: %w", err)
	}
	verdict, err := v.videoChecks.Checker.Check(ctx, video.CheckTask{
		Model: req.Model, Prompt: promptPayload, Response: responsePayload,
		Randomness: randomness, Ask: ask,
	}, func(ctx context.Context, run func(string) (*http.Response, error)) (*http.Response, error) {
		return v.engine.doWithLockedNode(ctx, observability.PathValidate, req.Model, req.EscrowID, run)
	})
	switch {
	case errors.Is(err, video.ErrCheckRunning):
		return nil, fmt.Errorf("%w: %w", devshardpkg.ErrValidationDeferred, err)
	case errors.Is(err, video.ErrNotOpened) && (connect.CodeOf(err) == connect.CodePermissionDenied || connect.CodeOf(err) == connect.CodeOutOfRange):
		// An honest executor may refuse too: an owner who signs the finish's diff twice gives two hosts different random values, and a finish may arrive here after the ML node has dropped the video's steps.
		return nil, fmt.Errorf("%w: %w", devshardpkg.ErrValidationNotComparable, err)
	case errors.Is(err, video.ErrNotOpened):
		return v.judgeUnopenedVideo(ctx, req, classifyPayloadFetchError(ctx, err))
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

// judgeUnopenedVideo decides on a video its executor did not hand over. An executor may be away for a while, so only a try near the deadline becomes an invalid vote, and only when cause is the executor's fault.
func (v *Validator) judgeUnopenedVideo(ctx context.Context, req devshardpkg.ValidateRequest, cause error) (*devshardpkg.ValidateResult, error) {
	deadline, err := v.videoChecks.OpenDeadline(req.EscrowID, req.InferenceID)
	if err != nil {
		return nil, fmt.Errorf("find the deadline for opening a video: %w", err)
	}
	left := time.Until(deadline)
	if left <= 0 {
		return nil, fmt.Errorf("%w: the time to open the video is over: %w", devshardpkg.ErrValidationNotComparable, cause)
	}
	if left > lastTriesTime || !errors.Is(cause, errExecutorPayloadFault) {
		return nil, &devshardpkg.DeferredValidation{Wait: nextTryPause, Cause: cause}
	}
	verdict := executorFaultVerdict(ctx, v.phase, req, resolveValidationEpoch(v.phase, req.EpochID), cause, v.voteFalseOnFetchFailure)
	if verdict == nil {
		return nil, fmt.Errorf("%w: %w", devshardpkg.ErrValidationNotComparable, cause)
	}
	verdict.Reason = videoNotOpenedReason
	return verdict, nil
}

// executorStep reaches the executor at its address on the chain, over the signed connection its payloads come through.
func (v *Validator) executorStep(req devshardpkg.ValidateRequest) (video.ExecutorStep, error) {
	executor, err := v.bridge.GetHostInfo(req.ExecutorAddress)
	if err != nil {
		return nil, fmt.Errorf("get executor info: %w", err)
	}
	rpc := v.payloadRPC(executor.URL, req.ExecutorAddress, req.EscrowID)
	if rpc == nil {
		return nil, fmt.Errorf("%w: no connection to the executor", devshardpkg.ErrValidationNotComparable)
	}
	return func(ctx context.Context, randomness, answerHash []byte, write func(piece []byte) error) error {
		err := rpc.OpenVideo(ctx, &rpcpb.OpenVideoRequest{InferenceId: req.InferenceID, Randomness: randomness, AnswerHash: answerHash}, write)
		if err != nil && rpc.DoorRefused() && !transport.OutboundPeersReleased() && escrowOpen(v.bridge, req.EscrowID) {
			err = tagExecutorUnavailable(err)
		}
		if isExecutorNotReady(err) {
			return fmt.Errorf("%w: %w", video.ErrTryAgain, err)
		}
		return err
	}, nil
}

func isExecutorNotReady(err error) bool {
	if transport.IsRetryableNonInference(err) || errors.Is(err, transport.ErrPeerNotReady) {
		return true
	}
	code := connect.CodeOf(err)
	return code == connect.CodeFailedPrecondition || code == connect.CodeUnauthenticated
}
