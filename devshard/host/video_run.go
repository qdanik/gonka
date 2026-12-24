package host

import (
	"bytes"
	"context"
	"sync"
	"time"

	"devshard"
	"devshard/logging"
	"devshard/types"
)

// videoEndWait bounds the wait for the finish of a video whose session has ended. A verifier reads a failed call as silence, so it stays far below that call's timeout.
const videoEndWait = 30 * time.Second

// endedSessionWait is how long a voter waits for an executor once the session has left Active. The gateway gives the voter no longer than the voter's client gives the executor, so a host that hangs must be cut off sooner. It stays above videoEndWait.
const endedSessionWait = time.Minute

// videoRun is a video this host is making. done closes once the run is over and its finish is queued.
type videoRun struct {
	prompt []byte
	done   chan struct{}
}

// videoRuns are the host's videos by inference ID. Host.mu guards them. endSession closes sessionEnded once the session leaves Active.
type videoRuns struct {
	running      map[uint64]videoRun
	sessionEnded <-chan struct{}
	endSession   func()
}

func newVideoRuns() videoRuns {
	sessionEnded := make(chan struct{})
	return videoRuns{running: make(map[uint64]videoRun), sessionEnded: sessionEnded, endSession: sync.OnceFunc(func() { close(sessionEnded) })}
}

// startVideoRun reports whether job makes a video. If so it is provable from now on and ends with the session.
func (h *Host) startVideoRun(job *devshard.ExecuteRequest) bool {
	canonicalPrompt, err := devshard.CanonicalizeJSON(job.Prompt)
	if err != nil || !devshard.IsVideoRequest(canonicalPrompt) {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.videos.running[job.InferenceID] = videoRun{prompt: canonicalPrompt, done: make(chan struct{})}
	job.SessionEnded = h.videos.sessionEnded
	return true
}

// releaseVideoRunLocked must run after the finish is queued: VideoRequest promises one or the other. Caller holds h.mu.
func (h *Host) releaseVideoRunLocked(inferenceID uint64) {
	if run, ok := h.videos.running[inferenceID]; ok {
		close(run.done)
		delete(h.videos.running, inferenceID)
	}
}

// endVideosAfterActiveLocked ends every running video once the session has left Active. Caller holds h.mu.
func (h *Host) endVideosAfterActiveLocked() {
	if h.sm.Phase() != types.PhaseActive {
		h.videos.endSession()
	}
}

// VideoRequest returns the prompt of the video this host is making for inferenceID, or nil when it makes none. Read the mempool after it: a run that ended in between has its finish there. Once the session has left Active the run is ending, so the call waits for it and returns nil.
func (h *Host) VideoRequest(ctx context.Context, inferenceID uint64) []byte {
	h.mu.Lock()
	run, isRunning := h.videos.running[inferenceID]
	isActive := h.sm.Phase() == types.PhaseActive
	h.mu.Unlock()
	if !isRunning || isActive {
		return run.prompt
	}
	ctx, cancel := context.WithTimeout(ctx, videoEndWait)
	defer cancel()
	select {
	case <-run.done:
	case <-ctx.Done():
		logging.Warn("a video did not end with its session in time", "subsystem", "host",
			"escrow_id", h.escrowID, "inference_id", inferenceID, "error", ctx.Err())
	}
	return nil
}

// askExecutor challenges the executor for its finish or for the video it is making, with a nil payload and no diffs.
func askExecutor(ctx context.Context, executor ExecutorClient, inferenceID uint64, isActive bool) (mempool []*types.DevshardTx, videoRequest []byte, err error) {
	if !isActive {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, endedSessionWait)
		defer cancel()
	}
	_, mempool, videoRequest, err = executor.ChallengeReceipt(ctx, inferenceID, nil, nil)
	return mempool, videoRequest, err
}

// provesVideo reports whether videoRequest is the prompt that rec committed to, and asks for a video. The hash keeps a host from passing a text off as one.
func provesVideo(videoRequest []byte, rec *types.InferenceRecord) bool {
	canonicalPrompt, err := devshard.CanonicalizeJSON(videoRequest)
	if err != nil || !devshard.IsVideoRequest(canonicalPrompt) {
		return false
	}
	promptHash, err := devshard.CanonicalPromptHash(canonicalPrompt)
	return err == nil && bytes.Equal(promptHash, rec.PromptHash)
}
