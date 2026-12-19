# 2. Money and accounting

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

An escrow holds a user's money. Every branch that touches a balance, a fee or a nonce is checked for who pays, and for whether the books still balance.

## 2.1 Conservation is checked with independent terms

An invariant that the amounts add up (escrow equals payouts plus fees plus refund) MUST compute each term independently. A term computed as the total minus the others MUST NOT be used to prove the invariant.

Why: with a residual term the equation holds by construction, so the check passes while money is lost or created.

Bad:

```go
func checkConserved(escrow, payouts, fees uint64) bool {
	refund := escrow - payouts - fees
	return payouts+fees+refund == escrow
}
```

Good:

```go
func checkConserved(escrow, payouts, fees, refund uint64) bool {
	return payouts+fees+refund == escrow
}
```

Enforced by: the review skills; review.

## 2.2 Arithmetic on money handles overflow, remainder and zero

Each sum, product and division on an amount MUST check overflow and underflow, MUST assign the remainder of a split to a named recipient, and MUST define the result at a zero price or zero fee.

Why: a wrapped uint64 turns a refund into a payout of nearly the maximum, and a truncated division loses the remainder from the books without an error.

Bad:

```go
func splitFee(total uint64, slots uint64) uint64 {
	return total / slots
}
```

Good:

```go
func splitFee(total, slots uint64) (perSlot, remainder uint64, err error) {
	if slots == 0 {
		return 0, 0, errNoSlots
	}
	return total / slots, total % slots, nil
}
```

Enforced by: review; `golangci-lint run --default=none --enable=gosec` locally reports narrowing integer conversions.

## 2.3 Every skip, throttle, pause and retry names who pays

A branch that skips, throttles, pauses, quarantines or retries work MUST be written, and reviewed, with the answer to four questions: what happens to the nonce, who pays the fee, which host is charged a miss, and what the user waits. The work MUST be either retried or visibly dropped, and no state needed by the next step may be forgotten before that step runs.

Why: a throttle that returns after the nonce was committed leaves a ghost nonce. The user pays the fee for no work, the nonce budget shrinks toward its cap, and the host that dodged the work shows no miss.

Bad:

```go
func (p *picker) dispatch(nonce uint64, host string) error {
	p.reserveNonce(nonce)
	if p.busy(host) {
		return errHostBusy
	}
	return p.send(nonce, host)
}
```

Good:

```go
func (p *picker) dispatch(nonce uint64, host string) error {
	if p.busy(host) {
		return errHostBusy
	}
	p.reserveNonce(nonce)
	return p.send(nonce, host)
}
```

Enforced by: the review skills (the cost question is asked of every new skip, throttle, pause, quarantine, retry and timeout branch); review.

## 2.4 Bound load by pacing, never by dropping accounted work

A mechanism that limits the load a component puts on others MUST pace the work (delay it, batch it, vote it in rounds). It MUST NOT drop work that has already been accounted (a probe whose timeout must be voted, a nonce already issued) to stay under a limit.

Why: dropping accounted work erases the evidence the protocol uses to score hosts, and it leaves a nonce spent with no outcome.

Bad:

```go
func (v *voter) submit(b voteBatch) {
	if v.pending > maxPendingVotes {
		return
	}
	v.queue <- b
}
```

Good:

```go
func (v *voter) submit(ctx context.Context, b voteBatch) error {
	select {
	case v.queue <- b:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("vote batch not queued: %w", ctx.Err())
	}
}
```

Enforced by: the review skills; review.

## 2.5 A guard on a request is verified on the response and applied before accounting

A limit, floor or cap that shapes a request (a minimum or maximum token count, a size bound) MUST be applied before the escrow is charged, and the response MUST be verified to have honoured it. A guard added at a layer where an upstream layer already applies it MUST be removed, not repeated.

Why: a guard applied after accounting charges for work other than what runs, and a guard that only shapes the request lets the party that answers ignore it.

Bad:

```go
func (g *gateway) handle(req chatRequest) error {
	g.escrow.charge(req.MaxTokens)
	req.MaxTokens = max(req.MaxTokens, minTokens)
	return g.forward(req)
}
```

Good:

```go
func (g *gateway) handle(req chatRequest) (chatResponse, error) {
	req.MaxTokens = max(req.MaxTokens, minTokens)
	g.escrow.charge(req.MaxTokens)
	resp, err := g.forward(req)
	if err != nil {
		return chatResponse{}, err
	}
	return resp, verifyHonoured(resp, req.MaxTokens)
}
```

Enforced by: the review skills; review.

## 2.6 A cost saving names the point after which the cost is committed

A change that claims to save work or money MUST name the step after which the cost is already committed. A saving that acts after that step (cancelling a request the host has already accepted and voted on) MUST NOT be claimed.

Why: once a nonce is committed the host completes the work and is paid for it whatever the caller does next. Cancelling afterwards adds code and saves nothing; the only lever is how often the second attempt is dispatched.

Bad:

```go
func (r *racer) settle(winner, loser *attempt) {
	loser.cancel()
	r.metrics.savedTokens.Add(loser.expectedTokens)
}
```

Good:

```go
func (r *racer) shouldHedge(waited time.Duration) bool {
	return waited >= r.firstTokenDeadline
}
```

Enforced by: review.
