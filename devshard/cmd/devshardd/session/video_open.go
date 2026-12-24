package session

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"connectrpc.com/connect"

	"devshard/cmd/devshardd/video"
	"devshard/host"
	"devshard/logging"
	"devshard/storage"
	"devshard/transport"
	"devshard/transport/rpcpb"
	"devshard/transport/rpcserver"
	"devshard/types"
)

// maxVideoOpenTime is how long an ML node keeps the steps of a video. After it an honest executor cannot open one.
const maxVideoOpenTime = 3 * time.Hour

// SetVideoSteps lets members of a group check this host's videos. Without it every such call is refused.
func (m *HostManager) SetVideoSteps(runner *video.Runner) {
	m.videoSteps = runner
}

// ServeOpenVideo opens one step of a finished video of this host. PayloadHandler already checked that the caller is in the group. FailedPrecondition means that this host has not seen the finish in a diff yet, so the caller may try again. OutOfRange means that the video is older than maxVideoOpenTime or unknown here, so no try can succeed and the executor may be honest.
func (m *HostManager) ServeOpenVideo(ctx context.Context, core rpcserver.SessionCore, req *rpcpb.OpenVideoRequest, send func(piece []byte) error) error {
	srv, isServer := core.(*transport.Server)
	if !isServer {
		return connect.NewError(connect.CodeUnimplemented, errors.New("method is not implemented"))
	}
	if length := len(req.GetAnswerHash()); length != 0 && length != sha256.Size {
		return connect.NewError(connect.CodeInvalidArgument, errors.New("answer_hash is not a SHA-256"))
	}
	escrowHost, inferenceID := srv.Host(), req.GetInferenceId()
	if err := checkOpenable(escrowHost, inferenceID); err != nil {
		return err
	}
	randomness, err := host.DeriveCheckRandomness(m.store, escrowHost.EscrowID(), inferenceID, escrowHost.LatestNonce())
	if err != nil {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("this host has no diff with the finish"))
	}
	if !bytes.Equal(req.GetRandomness(), randomness) {
		return connect.NewError(connect.CodePermissionDenied, errors.New("the random value is not the one of this inference"))
	}

	// Any other error of MadeAt comes back from OpenStep, which reads the same record.
	madeAt, err := m.videoSteps.MadeAt(escrowHost.EscrowID(), inferenceID)
	if errors.Is(err, video.ErrNotFound) || err == nil && time.Since(madeAt) > maxVideoOpenTime {
		return connect.NewError(connect.CodeOutOfRange, errors.New("the video is too old to open, or this host keeps nothing about it"))
	}

	err = m.videoSteps.OpenStep(ctx, escrowHost.EscrowID(), inferenceID, randomness, req.GetAnswerHash(), send)
	if errors.Is(err, video.ErrNotFound) {
		return connect.NewError(connect.CodeNotFound, video.ErrNotFound)
	}
	if err != nil {
		logging.Warn("a video was not opened to another host", "escrow_id", escrowHost.EscrowID(), "inference_id", inferenceID, "error", err)
		return connect.NewError(connect.CodeInternal, errors.New("the video was not opened"))
	}
	return nil
}

func checkOpenable(escrowHost *host.Host, inferenceID uint64) error {
	_, record, isKnown := escrowHost.SnapshotForTimeout(inferenceID)
	if isKnown && !escrowHost.SlotIDs()[record.ExecutorSlot] {
		return connect.NewError(connect.CodeNotFound, errors.New("another host executed the inference"))
	}
	if !isKnown || record.Status == types.StatusPending || record.Status == types.StatusStarted {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("the inference is not finished here"))
	}
	if record.Status != types.StatusFinished && record.Status != types.StatusChallenged {
		return connect.NewError(connect.CodeNotFound, errors.New("the inference is past its checks"))
	}
	return nil
}

// VideoRandomness returns the value that picks the step of a video this host checks. It is the same on every host that has the diff with the finish.
func (m *HostManager) VideoRandomness(escrowID string, inferenceID uint64) ([]byte, error) {
	srv, isLoaded := m.existingServer(escrowID)
	if !isLoaded {
		return nil, storage.ErrSessionNotFound
	}
	return host.DeriveCheckRandomness(m.store, escrowID, inferenceID, srv.Host().LatestNonce())
}

// VideoOpenDeadline returns until when an executor that does not open its video may get a vote for it. The time starts when this host stored the finish, because a video may take longer than any time counted from its order.
func (m *HostManager) VideoOpenDeadline(escrowID string, inferenceID uint64) (time.Time, error) {
	srv, isLoaded := m.existingServer(escrowID)
	if !isLoaded {
		return time.Time{}, storage.ErrSessionNotFound
	}
	escrow, _, isKnown := srv.Host().SnapshotForTimeout(inferenceID)
	if !isKnown {
		return time.Time{}, types.ErrInferenceNotFound
	}
	storedAt, err := host.FinishStoredAt(m.store, escrowID, inferenceID, srv.Host().LatestNonce())
	if err != nil {
		return time.Time{}, err
	}
	return storedAt.Add(videoOpenTime(escrow.Config)), nil
}

func videoOpenTime(config types.SessionConfig) time.Duration {
	return min(time.Duration(config.InferenceSealGraceSeconds)*time.Second, maxVideoOpenTime)
}
