package transport

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
)

const (
	// attachLogInterval is the least time between two WARN lines for one host's failing Attach.
	attachLogInterval = time.Minute
	// attachRateLimitDefaultWait is the wait after a 429 that carries no Retry-After.
	attachRateLimitDefaultWait = 30 * time.Second
	// attachRateLimitMax caps the wait after a 429, Retry-After included.
	attachRateLimitMax = 60 * time.Second
)

// rateLimitStatusPrefix starts the message connect-go gives a bare HTTP 429 (the status line, "429 Too Many Requests").
var rateLimitStatusPrefix = strconv.Itoa(http.StatusTooManyRequests) + " "

// isAttachRateLimited reports whether an Attach was refused with HTTP 429.
// connect-go maps a bare 429 from a proxy to Unavailable with the status line as the message.
// A host's own quota refusal arrives as ResourceExhausted.
func isAttachRateLimited(err error) bool {
	if isQuotaResourceExhausted(err) {
		return true
	}
	var ce *connect.Error
	return errors.As(err, &ce) && ce.Code() == connect.CodeUnavailable && strings.HasPrefix(ce.Message(), rateLimitStatusPrefix)
}

// attachRateLimitWait is how long the Attach loop waits after a 429, before it takes the larger of this and its ordinary backoff.
// The base is the Retry-After the error carries, else attachRateLimitDefaultWait, capped at attachRateLimitMax.
// Jitter adds up to half the base again, and the sum is capped at attachRateLimitMax.
func (c PeerConnConfig) attachRateLimitWait(err error) time.Duration {
	base := connectRetryAfter(err)
	if base <= 0 {
		base = attachRateLimitDefaultWait
	}
	base = min(base, attachRateLimitMax)
	wait := base + c.jitter(base) - base/2
	return min(wait, attachRateLimitMax)
}

// attachFailureLog decides which failed Attach attempts reach the log.
// Only the attach loop goroutine touches it.
type attachFailureLog struct {
	downSince  time.Time
	total      int
	pending    int
	lastLogged time.Time
}

// failed records one failed Attach and reports whether to log it, with the failures since the last logged line.
func (l *attachFailureLog) failed(now time.Time) (shouldLog bool, count int) {
	if l.total == 0 {
		l.downSince = now
	}
	l.total++
	l.pending++
	if now.Sub(l.lastLogged) < attachLogInterval {
		return false, 0
	}
	count = l.pending
	l.pending = 0
	l.lastLogged = now
	return true, count
}

// recovered ends a failure run and returns its length and duration, or false when no attempt had failed.
func (l *attachFailureLog) recovered(now time.Time) (failures int, down time.Duration, ok bool) {
	if l.total == 0 {
		return 0, 0, false
	}
	failures, down = l.total, now.Sub(l.downSince)
	*l = attachFailureLog{}
	return failures, down, true
}
