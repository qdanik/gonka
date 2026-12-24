package journal

import (
	"devshard/cmd/gateway/internal/logkey"
	"devshard/cmd/gateway/store"
)

// RequestedCheckFinished writes what became of an answer somebody sent to a check. See ../docs/operations.md, "Requested checks".
func (j *Journal) RequestedCheckFinished(check store.RequestedCheck) {
	j.emitLine(KindRequestedCheck, func(lines logSink) {
		lines.Info("requested check finished", logkey.Escrow, check.EscrowID, logkey.Nonce, check.Nonce,
			logkey.Executor, check.Executor, logkey.Result, check.State, logkey.Reason, check.Reason,
			logkey.AskedBy, check.AskedBy, logkey.CheckedBy, check.Host, logkey.VotesValid, check.VotesValid, logkey.VotesInvalid, check.VotesInvalid)
	})
}
