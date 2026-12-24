package user

import (
	"context"
	"fmt"

	"golang.org/x/sync/errgroup"

	"devshard/logging"
	"devshard/types"
)

// maxVideosSettledAtOnce bounds the vote calls one finalize has in flight.
const maxVideosSettledAtOnce = 8

// SetVideoNonces gives the session a lookup of its escrow's videos, so that Finalize can settle the unfinished ones. Call it before the session is shared.
func (s *Session) SetVideoNonces(lookup func(ctx context.Context) ([]uint64, error)) {
	s.videoNonces = lookup
}

// nextRoundSettles reports whether the next finalize round is the one that drains every open record.
func (s *Session) nextRoundSettles() bool {
	escrow := s.sm.SnapshotStateNoInferences()
	return escrow.Phase == types.PhaseFinalizing && escrow.LatestNonce+1 >= escrow.FinalizeNonce+uint64(len(s.group))
}

// settleUnfinishedVideos queues, for each video that is still started, what the last round needs so that the drain does not pay it in full. Texts are left to the drain.
func (s *Session) settleUnfinishedVideos(ctx context.Context) error {
	if s.videoNonces == nil {
		return nil
	}
	nonces, err := s.videoNonces(ctx)
	if err != nil {
		return fmt.Errorf("list the videos of escrow %s: %w", s.escrowID, err)
	}
	var settling errgroup.Group
	settling.SetLimit(maxVideosSettledAtOnce)
	for _, nonce := range nonces {
		if record, isLive := s.sm.GetInference(nonce); isLive && record.Status == types.StatusStarted {
			settling.Go(func() error { return s.settleUnfinishedVideo(ctx, nonce) })
		}
	}
	return settling.Wait()
}

// settleUnfinishedVideo fails only when ctx ends. The executor gets the diffs it missed first: while it thinks the session is active it has no finish to give.
func (s *Session) settleUnfinishedVideo(ctx context.Context, nonce uint64) error {
	const reason = types.TimeoutReason_TIMEOUT_REASON_EXECUTION
	if err := s.sendCatchUp(ctx, int(nonce%uint64(len(s.group)))); err != nil {
		logging.Warn("catching up the executor of an unfinished video failed", "subsystem", "finalize", "escrow", s.escrowID, "nonce", nonce, "error", err)
	}
	votes, recovery, _, err := s.CollectTimeoutVotes(ctx, nonce, reason, nil, s.TimeoutVerifiers(), nil)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		logging.Warn("collecting votes on an unfinished video failed", "subsystem", "finalize", "escrow", s.escrowID, "nonce", nonce, "error", err)
	}
	hasQuorum := s.HasSufficientTimeoutVotes(votes)

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, tx := range recoveryTxsForReason(reason, recovery) {
		s.addPendingFromHostLocked(recoveryHostIdx, nil, tx)
	}
	// Queued beside a finish on purpose: a diff applies the finish first, and one that does not apply must not shield the executor from the votes.
	if hasQuorum {
		s.addPendingTx(timeoutInferenceTx(nonce, reason, votes))
	}
	if !hasQuorum && !HasMsgFinish(s.pendingTxs, nonce) {
		logging.Warn("an unfinished video settles at its full price", "subsystem", "finalize", "escrow", s.escrowID, "nonce", nonce, "votes", len(votes))
	}
	return nil
}
