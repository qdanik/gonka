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
	// attachLogInterval is the least time between two WARN lines within one run of failed Attaches.
	attachLogInterval = time.Minute
	// attachRateLimitDefaultWait is the wait after a 429 that carries no Retry-After.
	attachRateLimitDefaultWait = 30 * time.Second
	// attachRateLimitMax caps the wait after a 429, Retry-After included.
	attachRateLimitMax = 60 * time.Second
)

// rateLimitStatusPrefix starts the status line of an HTTP 429, "429 Too Many Requests".
var rateLimitStatusPrefix = strconv.Itoa(http.StatusTooManyRequests) + " "

// isAttachRateLimited reports whether an Attach was refused with HTTP 429.
// connect-go maps a proxy's bare 429 to Unavailable with the status line as the message, after "HTTP status " on gRPC.
// A host's own quota refusal arrives as ResourceExhausted.
func isAttachRateLimited(err error) bool {
	if isQuotaResourceExhausted(err) {
		return true
	}
	var ce *connect.Error
	return errors.As(err, &ce) && ce.Code() == connect.CodeUnavailable &&
		strings.HasPrefix(strings.TrimPrefix(ce.Message(), "HTTP status "), rateLimitStatusPrefix)
}

// attachRateLimitWait returns the jittered wait a 429 asks for, capped at attachRateLimitMax.
// The Attach loop takes the larger of it and its backoff.
func (c PeerConnConfig) attachRateLimitWait(err error) time.Duration {
	base := connectRetryAfter(err)
	if base <= 0 {
		base = attachRateLimitDefaultWait
	}
	base = min(base, attachRateLimitMax)
	wait := base + c.jitter(base) - base/2
	return min(wait, attachRateLimitMax)
}

func (c *RPCClient) AttachRateLimited() (remaining time.Duration, limited bool) {
	if c == nil || c.conn == nil {
		return 0, false
	}
	until := c.conn.rateLimitedUntil.Load()
	if until == 0 {
		return 0, false
	}
	return max(0, time.Duration(until-c.conn.cfg.now().UnixNano())), true
}

// attachFailureLog decides which failed Attach attempts reach the log.
// Only the attach loop goroutine touches it.
type attachFailureLog struct {
	downSince        time.Time
	totalFailures    int
	unloggedFailures int
	lastLogged       time.Time
}

// failed records one failed Attach and reports whether to log it, with the failures since the last logged line.
func (l *attachFailureLog) failed(now time.Time) (shouldLog bool, count int) {
	if l.totalFailures == 0 {
		l.downSince = now
	}
	l.totalFailures++
	l.unloggedFailures++
	if now.Sub(l.lastLogged) < attachLogInterval {
		return false, 0
	}
	count = l.unloggedFailures
	l.unloggedFailures = 0
	l.lastLogged = now
	return true, count
}

// recovered ends a failure run and returns its length and duration, or false when no attempt had failed.
func (l *attachFailureLog) recovered(now time.Time) (failures int, down time.Duration, ok bool) {
	if l.totalFailures == 0 {
		return 0, 0, false
	}
	failures, down = l.totalFailures, now.Sub(l.downSince)
	*l = attachFailureLog{}
	return failures, down, true
}
