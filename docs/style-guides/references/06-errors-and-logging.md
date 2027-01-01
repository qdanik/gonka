# 6. Errors and logging

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

An error is information for a caller who must decide what to do. It is returned, classified by a value the caller can test, and never replaced by an empty result.

## 6.1 Errors are wrapped and classified by value, not by text

An error MUST be wrapped with `%w` and context, and a caller that branches on its kind MUST test a sentinel, a type or a registered code with `errors.Is` or `errors.As`. Code MUST NOT inspect `err.Error()`. A chain handler MUST return an error with a registered code so clients can classify it.

Why: matching log text breaks when a message is reworded or wrapped. Two paths that classify the same failure by different means behave differently in the same release.

Bad:

```go
func isInsufficient(err error) bool {
	return strings.Contains(err.Error(), "insufficient funds")
}
```

Good:

```go
var errInsufficientFunds = errors.New("insufficient funds")

func isInsufficient(err error) bool {
	return errors.Is(err, errInsufficientFunds)
}
```

Enforced by: review; `golangci-lint run --default=none --enable=errorlint` locally catches comparison with `==` and wrapping with `%v`, not matching on text.

## 6.2 An error is returned or logged, never dropped

A function MUST return an error it cannot handle. An error that is ignored on purpose MUST have a reason stated at the call, and a comment that says something is logged MUST sit next to a log call.

Why: an error assigned to `_` hides the failing path from every test and every operator. A comment that promises a log line that does not exist makes a reviewer trust a path that is silent.

Bad:

```go
func (s *store) flush() {
	_ = s.db.Save(s.pending)
}
```

Good:

```go
func (s *store) flush() error {
	if err := s.db.Save(s.pending); err != nil {
		return fmt.Errorf("flush pending records: %w", err)
	}
	return nil
}
```

Enforced by: review; `golangci-lint run --default=none --enable=errcheck` locally reports an unchecked error, and the chain module's own configuration switches that linter off.

## 6.3 A failure to restore state at startup is surfaced

A component that cannot load state it needs at startup MUST fail the start or report the failure at an alerting level. It MUST NOT continue with an empty state.

Why: a gateway that quietly starts without the escrows it should resume stops serving the models those escrows funded, and nothing says why.

Bad:

```go
func (g *gateway) start() {
	escrows, _ := g.store.LoadEscrows()
	g.escrows = escrows
}
```

Good:

```go
func (g *gateway) start() error {
	escrows, err := g.store.LoadEscrows()
	if err != nil {
		return fmt.Errorf("restore escrows: %w", err)
	}
	g.escrows = escrows
	return nil
}
```

Enforced by: the review skills (removal and move inventories include startup restore); review.

## 6.4 A final failure is not retried

A retry loop MUST distinguish a transient failure from a final one. A transaction the chain committed and rejected MUST NOT be broadcast again, and a retry MUST be bounded and paced.

Why: a re-broadcast of a rejected transaction fails the same way each tick and costs a fee or a request each time. Several attempts per escrow multiply with the number of escrows.

Bad:

```go
func (b *broadcaster) settle(msg settlementMsg) {
	for {
		if err := b.send(msg); err == nil {
			return
		}
	}
}
```

Good:

```go
func (b *broadcaster) settle(ctx context.Context, msg settlementMsg) error {
	var lastErr error
	for attempt := 0; attempt < maxBroadcastAttempts; attempt++ {
		lastErr = b.send(ctx, msg)
		if lastErr == nil || errors.Is(lastErr, errRejected) {
			return lastErr
		}
		if err := b.wait(ctx, attempt); err != nil {
			return err
		}
	}
	return fmt.Errorf("%w: %w", errBroadcastExhausted, lastErr)
}
```

Enforced by: the review skills; review.

## 6.5 A failing primary path still runs the fallback

When a primary proof or claim path fails, the fallback (vote, timeout, retry) MUST still run, and a failure MUST NOT end a dispute in the favour of the accused party.

Why: a dispute that depends on one path ends the moment that path errors, and the party with something to hide only has to make it error.

Bad:

```go
func (h *host) resolve(c claim) error {
	if err := h.proveClaim(c); err != nil {
		return err
	}
	return h.vote(c)
}
```

Good:

```go
func (h *host) resolve(c claim) error {
	if err := h.proveClaim(c); err != nil {
		h.log.Warn("claim proof failed, falling back to vote", "error", err)
	}
	return h.vote(c)
}
```

Enforced by: the review skills.

## 6.6 A log-once guard is keyed by every input that changes the output

A memo, de-duplication or log-once guard MUST be keyed by every input that changes what it guards, and a failed lookup MUST be remembered for a bounded time so it is not retried on every tick.

Why: a key that misses an input suppresses the line exactly when the payload changed, and an unmemoised failed lookup runs once per tick for as long as the cause lasts.

Bad:

```go
func (l *refusalLog) note(nonce uint64, reason string) {
	if l.seen[nonce] {
		return
	}
	l.seen[nonce] = true
	l.log.Info("refused", "nonce", nonce, "reason", reason)
}
```

Good:

```go
type refusalKey struct {
	nonce  uint64
	reason string
}

type refusalLog struct {
	seen *boundedSet[refusalKey]
	log  *slog.Logger
}

func (l *refusalLog) note(nonce uint64, reason string) {
	if !l.seen.add(refusalKey{nonce: nonce, reason: reason}) {
		return
	}
	l.log.Info("refused", "nonce", nonce, "reason", reason)
}
```

Enforced by: review.
