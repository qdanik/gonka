package store

import (
	"testing"
	"time"
)

// Test flow:
//  1. Store one finished video of a client, and others that differ in one thing: failed, still being made, another client's, another host's, another escrow's.
//  2. Assert only the first counts as served to that client by that host in that escrow.
func TestAFinishedVideoCountsAsServed(t *testing.T) {
	opened := openedStore(t, t.TempDir())
	for id, change := range map[string]func(video *VideoRecord){
		"finished":       func(*VideoRecord) {},
		"failed":         func(video *VideoRecord) { video.Status = VideoFailed },
		"in progress":    func(video *VideoRecord) { video.Status = VideoInProgress },
		"other client's": func(video *VideoRecord) { video.Caller = "other" },
		"other host's":   func(video *VideoRecord) { video.Participant = "other" },
		"other escrow's": func(video *VideoRecord) { video.EscrowID = "other" },
	} {
		video := VideoRecord{ID: id, Caller: "client", EscrowID: "7", Participant: "host", Status: VideoCompleted, CreatedAt: time.Unix(1, 0), Deadline: time.Unix(2, 0)}
		change(&video)
		if err := opened.SaveVideo(t.Context(), video); err != nil {
			t.Fatalf("SaveVideo(%s) = %v", id, err)
		}
	}
	requested, served, err := opened.ClientCheckUse(t.Context(), "client", "7", "host")
	if err != nil || requested != 0 || served != 1 {
		t.Fatalf("ClientCheckUse() = %d requested, %d served, %v, want 0, 1 and no error", requested, served, err)
	}
}
