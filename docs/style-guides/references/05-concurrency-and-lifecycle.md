# 5. Concurrency and lifecycle

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

A component that starts work owns stopping it, and a state that must outlive the process is saved before anyone is told it is safe.

## 5.1 A goroutine has an owner and a context

Every goroutine MUST have an owner that stops it and waits for it, and MUST receive a context from its caller. Code below the entry point MUST NOT call `context.Background()` for work done on behalf of a request or a component.

Why: a goroutine nobody waits for outlives its component and writes to a closed store. A fresh background context ignores shutdown and the caller's deadline, so one slow call blocks the process from stopping.

Bad:

```go
func (p *poller) start() {
	go func() {
		for {
			p.poll(context.Background())
			time.Sleep(p.interval)
		}
	}()
}
```

Good:

```go
func (p *poller) run(ctx context.Context) error {
	ticker := p.clock.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C():
			p.poll(ctx)
		}
	}
}
```

Enforced by: review; `golangci-lint run --default=none --enable=contextcheck,noctx` locally catches a lost context and an HTTP call without one, not a goroutine nobody waits for.

## 5.2 State is written before the waiter is woken

A send, close, broadcast or callback that wakes another goroutine MUST come after every write that goroutine reads next.

Why: the woken goroutine runs at once. A value written after the wake is read as its old value, and a cap or count is off by one only under load.

Bad:

```go
func (t *tracker) finish(res result) {
	close(t.done)
	t.result = res
}
```

Good:

```go
func (t *tracker) finish(res result) {
	t.result = res
	close(t.done)
}
```

Enforced by: the review skills (for each wake, what the waiter reads next); `go test -race`.

## 5.3 A lock covers every access and no outbound call

Every field read or written by more than one goroutine MUST be accessed under the same lock. A lock MUST NOT be held across a network call, a channel send or a callback. A semaphore MUST be released only after it was acquired.

Why: a lock held across an RPC stalls every other caller for the RPC's latency, and a release without an acquire panics or frees someone else's slot.

Bad:

```go
func (c *client) refresh(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	info, err := c.chain.Query(ctx)
	if err != nil {
		return err
	}
	c.info = info
	return nil
}
```

Good:

```go
func (c *client) refresh(ctx context.Context) error {
	info, err := c.chain.Query(ctx)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.info = info
	c.mu.Unlock()
	return nil
}
```

Enforced by: `go test -race` on the touched packages; the review skills.

## 5.4 State that must survive a restart is saved before it is acknowledged

A component MUST persist state it will need after a restart before it acknowledges the operation that created it. A store written by one binary MUST load in the next, and a rollback MUST NOT lose it. A schema version mismatch MUST migrate the data and MUST NOT drop stored tables.

Why: a crash between the acknowledgement and the write loses state the caller believes is safe. A version bump that drops tables discards accounting history on upgrade or rollback.

Bad:

```go
func (s *store) accept(rec ledgerRecord) error {
	s.ack(rec.ID)
	return s.db.Save(rec)
}

func (s *store) open(version int) error {
	if s.version() != version {
		return s.dropAllTables()
	}
	return nil
}
```

Good:

```go
func (s *store) accept(rec ledgerRecord) error {
	if err := s.db.Save(rec); err != nil {
		return fmt.Errorf("save record %d: %w", rec.ID, err)
	}
	s.ack(rec.ID)
	return nil
}

func (s *store) open(version int) error {
	for v := s.version(); v < version; v++ {
		if err := s.migrate(v); err != nil {
			return fmt.Errorf("migrate schema %d: %w", v, err)
		}
	}
	return nil
}
```

Enforced by: the review skills; a restart-mid-operation test.

## 5.5 State needed by a later step is kept until that step has run

A component MUST NOT forget a payload, record or decision before the step that needs it has completed. Cleanup runs after the consumer, and a failed consumer leaves the state in place.

Why: a refusal payload dropped before its vote is sent leaves the vote with nothing to attach, and the dispute is lost for want of evidence.

Bad:

```go
func (h *host) refuse(nonce uint64) error {
	payload := h.refusals[nonce]
	delete(h.refusals, nonce)
	return h.vote(nonce, payload)
}
```

Good:

```go
func (h *host) refuse(nonce uint64) error {
	if err := h.vote(nonce, h.refusals[nonce]); err != nil {
		return err
	}
	delete(h.refusals, nonce)
	return nil
}
```

Enforced by: the review skills; review.

## 5.6 A buffer scanned on every append scans only the new bytes

Code that searches a growing buffer on each append MUST resume from where the previous scan ended, minus the length of the pattern. A ring buffer or sliding window MUST NOT overwrite a slot before the window that owns it has been summed.

Why: rescanning bytes already scanned makes one long input quadratic, which is a request that costs the host a minute of CPU. A ring slot overwritten early undercounts, and an edge second counted twice overcounts.

Bad:

```go
func (s *splitter) write(chunk []byte) int {
	s.buf = append(s.buf, chunk...)
	return bytes.Index(s.buf, eventSeparator)
}
```

Good:

```go
func (s *splitter) write(chunk []byte) int {
	from := max(0, len(s.buf)-len(eventSeparator)+1)
	s.buf = append(s.buf, chunk...)
	if i := bytes.Index(s.buf[from:], eventSeparator); i >= 0 {
		return from + i
	}
	return -1
}
```

Enforced by: the review skills.

## 5.7 A wait has a fixed bound and says what it waited for

Every wait, retry loop and poll MUST have a fixed bound that is a named constant, and MUST fail with a message that names what it waited for. A loop without an exit and a deadline taken from a caller's context by accident are not bounds. A timeout MUST NOT be raised to hide a flake.

Why: an unbounded wait turns a lost event into a hung process with no message, and a raised timeout moves the flake to a slower machine.

Bad:

```go
func (c *client) awaitReady() {
	for !c.ready() {
	}
}
```

Good:

```go
func (c *client) awaitReady(clock sleeper) error {
	for attempt := 0; attempt < maxReadyChecks; attempt++ {
		if c.ready() {
			return nil
		}
		clock.Sleep(readyCheckInterval)
	}
	return fmt.Errorf("client not ready after %d checks", maxReadyChecks)
}
```

Enforced by: review.
