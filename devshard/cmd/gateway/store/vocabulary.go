package store

// Role is what an escrow is for in the rotation, as a row stores it.
type Role string

const (
	RoleUnset   Role = ""
	RoleTemp    Role = "temp"
	RoleRegular Role = "regular"
	RoleReserve Role = "reserve"
)

// VideoStatus is how far a generated video is, as a row stores it and a client reads it.
type VideoStatus string

const (
	VideoQueued     VideoStatus = "queued"
	VideoInProgress VideoStatus = "in_progress"
	VideoCompleted  VideoStatus = "completed"
	VideoFailed     VideoStatus = "failed"
)

// VideoFailure is why a video was not made, as a row stores it and a client reads it.
type VideoFailure string

const (
	VideoFailureNone           VideoFailure = ""
	VideoFailureRequestRefused VideoFailure = "request_refused"
	VideoFailureHostBusy       VideoFailure = "host_busy"
	VideoFailureGeneration     VideoFailure = "generation_failed"
	VideoFailureTimedOut       VideoFailure = "timed_out"
	VideoFailureHostSilent     VideoFailure = "host_unavailable"
	VideoFailureInterrupted    VideoFailure = "interrupted"
)

// CheckState is where a requested check stands, as a row stores it and a caller reads it. See ../checks/README.md, "States".
type CheckState string

const (
	CheckWaiting          CheckState = "waiting"
	CheckValid            CheckState = "valid"
	CheckVoteOpen         CheckState = "vote_open"
	CheckInvalidated      CheckState = "invalidated"
	CheckValidatedByVote  CheckState = "validated_by_vote"
	CheckVoteUnresolved   CheckState = "vote_unresolved"
	CheckNoHostCouldCheck CheckState = "no_host_could_check"
	CheckNoResult         CheckState = "no_result"
	CheckNotChecked       CheckState = "not_checked"
)

// CheckNote is why a requested check waits or was not made, as a row stores it and a caller reads it.
type CheckNote string

const (
	CheckNoteNone                CheckNote = ""
	CheckNoteTooLate             CheckNote = "too_late"
	CheckNoteNotFinished         CheckNote = "not_finished"
	CheckNoteExecutorUnreachable CheckNote = "executor_unreachable"
	CheckNoteEscrowClosed        CheckNote = "escrow_closed"
)
