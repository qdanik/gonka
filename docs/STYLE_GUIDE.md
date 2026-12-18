# Gonka Engineering Standard

This is the engineering standard for the Go code of this repository: the chain module, the host daemon, the gateway, the protocol package shared by the gateway and hosts, and the common libraries. The Python ML nodes and the Kotlin test harness keep the conventions of their own languages. Each rule here exists because a defect of its class reached review or a release in this code base more than once, or once at a real cost. A rule states what to do, the failure it prevents, a small example and how it is checked. Layers are named by role, not by path, so the guide stays true when code moves.

The words MUST, MUST NOT, SHOULD and MAY are used as in [RFC 2119](https://www.rfc-editor.org/rfc/rfc2119). A MUST is a rule a reviewer blocks a pull request on. A SHOULD is broken only for a reason the pull request states. A MAY is a choice.

## How the rules apply

- A rule binds new and changed code. A line you add or change meets it; a line you did not touch is not yours to rewrite (see [Existing code](#existing-code)).
- `gofmt` decides formatting and nothing here overrides it. An "Enforced by" line that names a linter means the author runs that linter locally, from the module directory, on the changed lines.
- "Enforced by: the review skills" means the gateway review and the protocol review, two procedures a reviewer runs over a diff. They are reviewer procedures, not repository tooling or CI. "Enforced by: review" means a human or agent reads the diff for it with no procedure behind it.
- Rules about consensus determinism, pinned versions, generated code and secrets are not style and are outside this guide.
- Examples are written for this guide with invented names. They show the shape of the defect and the fix, not code that exists. A snippet may show statements without their enclosing function, and a test snippet omits the Test flow block that rule 11.1 requires.

## Contents

1. [Protocol and wire compatibility](#1-protocol-and-wire-compatibility)
2. [Money and accounting](#2-money-and-accounting)
3. [Limits and back-pressure](#3-limits-and-back-pressure)
4. [Configuration](#4-configuration)
5. [Concurrency and lifecycle](#5-concurrency-and-lifecycle)
6. [Errors and logging](#6-errors-and-logging)
7. [Pagination and storage](#7-pagination-and-storage)
8. [Layer boundaries](#8-layer-boundaries)
9. [Naming and magic values](#9-naming-and-magic-values)
10. [Comments and docs](#10-comments-and-docs)
11. [Tests](#11-tests)
12. [Commits and pull requests](#12-commits-and-pull-requests)
- [Existing code](#existing-code)
- [Reviewer checklist](#reviewer-checklist)

## 1. Protocol and wire compatibility

Everything a host signs, hashes or sends to the chain or to another host is a contract with parties running other binaries. A change here is judged by what an old party computes from the new bytes, never by whether the new code agrees with itself.

### 1.1 Signed bytes of an existing message are byte-identical

The bytes signed or hashed for a message family that is live MUST NOT change. A change to what is signed MUST be a new message family or sit behind a version the chain selects, and a pinned byte fixture of the old encoding MUST stay green.

Why: a verifier recomputes the bytes from its own code. One reordered field, one appended byte or a changed domain tag makes every signature made before the change fail verification, and settlement is rejected for escrows already open.

Bad:

```go
func (r settlementRecord) signBytes() []byte {
	buf := encodeLegacy(r)
	return append(buf, byte(r.Priority))
}
```

Good:

```go
func (r settlementRecord) signBytes(version uint32) []byte {
	buf := encodeLegacy(r)
	if version >= versionPriority {
		buf = append(buf, byte(r.Priority))
	}
	return buf
}

func TestSignBytesLegacyPinned(t *testing.T) {
	got := settlementRecord{Amount: 7, Fee: 3}.signBytes(versionLegacy)
	require.Equal(t, legacyFixtureHex, hex.EncodeToString(got))
}
```

Enforced by: the review skills (a byte-level comparison of base and head encodings from one fixture); a regenerated golden is a finding until the diff proves the old bytes were never signed on chain.

### 1.2 A new field is signed and read by every verifier

A field added to a signed message MUST land inside the signed bytes, and every component that verifies the message, the chain included, MUST read the same field. A fixture that proves it MUST set every field to a non-zero value.

Why: an unsigned field is an unauthenticated claim that a dishonest party can change after signing. A fixture with a zero field hides the omission, because both encoders skip zero values.

Bad:

```go
func TestEncodersAgree(t *testing.T) {
	rec := settlementRecord{Amount: 7}
	require.Equal(t, encodeOld(rec), encodeNew(rec))
}
```

Good:

```go
func TestEncodersCoverEveryField(t *testing.T) {
	rec := settlementRecord{Amount: 7, Fee: 3, Priority: 9, Epoch: 11}
	require.Equal(t, 4, countEncodedFields(encodeNew(rec)))
	require.Equal(t, rec.Priority, decodeNew(encodeNew(rec)).Priority)
}
```

Enforced by: the review skills; review for the chain-side read.

### 1.3 Encoding for signing is deterministic

Bytes that are signed or hashed MUST be built in a fixed field order, from sorted keys, with no map iteration and no formatting of floats.

Why: Go randomises map iteration. Two hosts, or a host and the chain, produce different bytes for equal data and the state root diverges only on some runs.

Bad:

```go
func hostStatsBytes(stats map[string]uint64) []byte {
	var buf []byte
	for host, n := range stats {
		buf = append(buf, host...)
		buf = binary.BigEndian.AppendUint64(buf, n)
	}
	return buf
}
```

Good:

```go
func hostStatsBytes(stats map[string]uint64) []byte {
	hosts := make([]string, 0, len(stats))
	for host := range stats {
		hosts = append(hosts, host)
	}
	sort.Strings(hosts)
	var buf []byte
	for _, host := range hosts {
		buf = append(buf, host...)
		buf = binary.BigEndian.AppendUint64(buf, stats[host])
	}
	return buf
}
```

Enforced by: review; the round-trip fixture of rule 1.2 run twice.

### 1.4 Only the chain branches on a protocol version

Host and gateway code MUST NOT keep an arm for an older protocol major that its own binary refuses to serve. A version branch belongs where one component serves several versions at once, which is the chain settling escrows opened under each of them.

Why: a host rejects a session whose version differs from its own stamp, so the old arm has no production trigger. It is dead code with its own tests, and every later change must be reasoned through it.

Bad:

```go
func (s *session) apply(diff diffRecord) error {
	if s.version < versionNonceReserve {
		return s.applyLegacy(diff)
	}
	return s.applyCurrent(diff)
}
```

Good:

```go
func (s *session) apply(diff diffRecord) error {
	return s.applyCurrent(diff)
}
```

Enforced by: the review skills (a legacy arm in host or gateway code is a finding unless a production trigger is shown); review.

### 1.5 A chain parameter has a defined value when it is absent

Code that reads a parameter added after the chain started MUST define what an absent or zero value means (a compiled default, a refusal, never a silent zero). A value every host of a group must agree on, because it enters the state root, MUST be frozen on the escrow at creation and MUST NOT come from local configuration or a live read.

Why: an old chain returns zero for a field it does not know. A zero fee, a zero timeout or a zero threshold then changes behaviour without any error, and two hosts reading different sources compute different roots.

Bad:

```go
func feePerNonce(params chainParams) uint64 {
	return params.FeePerNonce
}
```

Good:

```go
func newEscrow(amount uint64, params chainParams) escrowInfo {
	fee := params.FeePerNonce
	if fee == 0 {
		fee = defaultFeePerNonce
	}
	return escrowInfo{Amount: amount, FeePerNonce: fee}
}
```

Enforced by: the review skills.

### 1.6 A field is copied at every hop, in both directions

A field added to a shared struct MUST be copied at every place the struct is converted (query result to info, info to cache entry and back, config to snapshot and back, the gateway's own read, test doubles). A conformance test with every field non-zero MUST cover each conversion.

Why: a hop that omits the field returns zero from the next read, so a cached or restored value silently differs from the one the chain returned.

Bad:

```go
func toCacheEntry(info escrowInfo) cacheEntry {
	return cacheEntry{Amount: info.Amount, Fee: info.Fee}
}
```

Good:

```go
func toCacheEntry(info escrowInfo) cacheEntry {
	return cacheEntry{Amount: info.Amount, Fee: info.Fee, FeePerNonce: info.FeePerNonce}
}

func TestCacheRoundTripKeepsEveryField(t *testing.T) {
	info := escrowInfo{Amount: 1, Fee: 2, FeePerNonce: 3}
	require.Equal(t, info, fromCacheEntry(toCacheEntry(info)))
}
```

Enforced by: the review skills (a table with one row per field and hop, copied or missing).

### 1.7 Every path that accepts an artifact enforces the same rules

When one artifact is accepted on several paths (live check and stored evidence, signer and verifier, host and gateway parser, replay and fresh response), each path MUST apply the same rules and MUST emit the same bytes for the same stored response. A parser of another party's stream MUST agree with that party's own parser on every edge input, proven by one fixture set run through both.

Why: a rule enforced on one path and skipped on another is bypassed through the weaker path. Replay that differs from the live bytes breaks every signature or hash computed over the stream.

Bad:

```go
func replayResponse(w io.Writer, stored storedResponse) error {
	_, err := w.Write(stored.Body)
	return err
}
```

Good:

```go
func replayResponse(w io.Writer, stored storedResponse) error {
	return writeFrames(w, stored.Frames)
}

func liveResponse(w io.Writer, upstream io.Reader) error {
	return writeFrames(w, readFrames(upstream))
}
```

Enforced by: the review skills; a shared fixture test run through both paths.

### 1.8 An unknown version selects nothing

A version tag MUST be resolved in one function. An empty or unknown tag MUST be refused there, or mapped to one documented default that every consumer shares. A parse failure MUST NOT silently pick a rule in one place and the opposite rule in another.

Why: two rules that default an unknown tag differently apply a new fee rule with an old floor rule to the same session. The result matches neither version and no test of either one catches it.

Bad:

```go
func feeRule(tag string) feeRuleSet {
	if _, err := parseVersion(tag); err != nil {
		return perNonceFees
	}
	return flatFees
}

func floorRule(tag string) floorRuleSet {
	if _, err := parseVersion(tag); err != nil {
		return legacyFloor
	}
	return strictFloor
}
```

Good:

```go
func resolveVersion(tag string) (version, error) {
	v, err := parseVersion(tag)
	if err != nil {
		return 0, fmt.Errorf("unknown protocol version %q: %w", tag, errVersionUnknown)
	}
	return v, nil
}
```

Enforced by: review.

### 1.9 A pre-check applies the rule the chain applies

A component that checks a message before the chain does (a gateway pre-verifying a settlement, a host validating a vote) MUST call the same rule function the chain uses, against live state, or MUST NOT check at all. A rejection the chain has committed is final and MUST NOT be retried.

Why: a pre-check that reads cached state or re-implements the rule passes payloads the chain rejects. The sender then re-broadcasts the same payload on every tick and pays for each attempt.

Bad:

```go
func (g *gateway) preVerify(msg settlementMsg) error {
	return verifyWithParams(msg, g.cachedParams)
}
```

Good:

```go
func (g *gateway) preVerify(ctx context.Context, msg settlementMsg) error {
	params, err := g.chain.LiveParams(ctx)
	if err != nil {
		return fmt.Errorf("read live params: %w", err)
	}
	return rules.VerifySettlement(msg, params)
}
```

Enforced by: the review skills.

## 2. Money and accounting

An escrow holds a user's money. Every branch that touches a balance, a fee or a nonce is checked for who pays, and for whether the books still balance.

### 2.1 Conservation is checked with independent terms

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

### 2.2 Arithmetic on money handles overflow, remainder and zero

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

### 2.3 Every skip, throttle, pause and retry names who pays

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

### 2.4 Bound load by pacing, never by dropping accounted work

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

### 2.5 A guard on a request is verified on the response and applied before accounting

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

### 2.6 A cost saving names the point after which the cost is committed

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

## 3. Limits and back-pressure

A limit is a promise about what a layer will accept. It is checked against what the layers around it accept, for every size of model and group, and under bursts as well as steady load.

### 3.1 A limit that replaces another is compared with the old ceiling per model

A change that replaces or removes a limit MUST compute the effective ceiling the new limit gives for every real model size and weight, compare it with the old ceiling in a table, and pin the result in a test. A widening MUST be a decision the pull request states.

Why: a replacement can be better on its own terms and still widen the old bound several times for one model class. Nothing but a load run notices, and hosts refuse requests until someone runs one.

Bad:

```go
func admit(inflightTokens, budgetTokens int) bool {
	return inflightTokens < budgetTokens
}
```

Good:

```go
func TestCeilingPerModelNotAboveOld(t *testing.T) {
	cases := []struct {
		model    string
		oldLimit int
	}{
		{"small", 370},
		{"large", 40},
	}
	for _, tc := range cases {
		require.LessOrEqual(t, effectiveConcurrency(tc.model), tc.oldLimit, tc.model)
	}
}
```

Enforced by: the review skills (a per-model old/new table is required for a replaced limit); review.

### 3.2 A limit is checked as burst plus sustained at every layer it crosses

For each new or changed limit the author MUST state, for every layer the request passes (peer bucket, proxy zone, server limiter), the burst and the sustained rate over the shortest window, and which layer refuses first. A limit MUST NOT be checked as one number.

Why: 1000 per 10 s equals 100 per second only in the long run. A layer with a burst of 600 refuses the first second of a legitimate spike, and the layer that refuses may not be the one that reports it.

Bad:

```go
limiter := rate.NewLimiter(rate.Limit(100), 100)
```

Good:

```go
func burstAllowed(layers []layerLimit) int {
	allowed := math.MaxInt
	for _, layer := range layers {
		allowed = min(allowed, layer.burst)
	}
	return allowed
}

func TestRefusesAtTheNarrowestLayer(t *testing.T) {
	require.Equal(t, 600, burstAllowed(testLayers))
}
```

Enforced by: the review skills; review.

### 3.3 A value from another party is bounded before it sizes anything

A length, count, key or integer received from a peer, a client, the environment or the chain MUST be checked against a named bound before it sizes an allocation, keys a cache, drives a loop, becomes a log field or enters a sum, multiplication or narrowing conversion. A cache keyed by such a value MUST have a capacity and an eviction.

Why: an unbounded lookup per distinct peer value, or an allocation of a peer-chosen size, lets one party grow memory or chain queries without limit. A decoder with no size limit on a frame is bounded only by the request timeout.

Bad:

```go
func readFrame(r io.Reader, size uint32) ([]byte, error) {
	buf := make([]byte, size)
	_, err := io.ReadFull(r, buf)
	return buf, err
}
```

Good:

```go
func readFrame(r io.Reader, size uint32) ([]byte, error) {
	if size > maxFrameBytes {
		return nil, fmt.Errorf("frame of %d bytes exceeds %d: %w", size, maxFrameBytes, errFrameTooLarge)
	}
	buf := make([]byte, size)
	_, err := io.ReadFull(r, buf)
	return buf, err
}
```

Enforced by: the review skills; review.

### 3.4 Caller input only narrows what the operator allows

A request header or body field MAY lower a limit or turn a feature off. It MUST NOT raise a limit, turn a feature on or bypass sampling that the operator's configuration set.

Why: a caller who can raise the operator's ceiling makes the ceiling decorative.

Bad:

```go
func maxTokens(operator int, requested int) int {
	if requested > 0 {
		return requested
	}
	return operator
}
```

Good:

```go
func maxTokens(operator int, requested int) int {
	if requested > 0 {
		return min(requested, operator)
	}
	return operator
}
```

Enforced by: the review skills.

### 3.5 A performance parameter comes with a measurement

A compression level, buffer or window size, flush interval, batch size or pool size MUST be accompanied in the pull request by a measurement on real traffic, and the code MUST keep it as a named constant or setting. A plausible default is a guess, not a choice.

Why: a guessed parameter is revisited only when it hurts. A per-frame flush with a fast compression level can double the bytes on the wire for small frames, and the author never sees it on a laptop.

Bad:

```go
zw, _ := gzip.NewWriterLevel(w, gzip.BestSpeed)
```

Good:

```go
const streamCompressionLevel = gzip.BestSpeed

func BenchmarkStreamCompressionLevels(b *testing.B) {
	for _, level := range []int{gzip.BestSpeed, gzip.DefaultCompression} {
		b.Run(strconv.Itoa(level), func(b *testing.B) { benchFrames(b, level, recordedFrames) })
	}
}
```

Enforced by: review.

### 3.6 A threshold derived from a cadence is re-derived when the cadence changes

When a change batches, joins, samples or delays events, every timeout, stall window or rate threshold that assumed the old cadence MUST be re-derived in the same change, and SHOULD be expressed in terms of the cadence it depends on.

Why: a stall window written for one event per second declares a healthy stream dead when events arrive in batches, and one left too wide keeps routing work to a hung host.

Bad:

```go
const stallAfter = 30 * time.Second
```

Good:

```go
const stallIntervals = 3

func stallAfter(flushInterval time.Duration) time.Duration {
	return stallIntervals * flushInterval
}
```

Enforced by: the review skills.

### 3.7 A guard has a caller on the live path

A new guard, limit or check MUST be called on the path real traffic takes, and its test MUST enter through that path's entry point. A guard that exists but has no caller, or that repeats a check an upstream layer already makes, MUST NOT be merged.

Why: a defined guard with no caller reads as protection in review and protects nothing. A duplicate guard hides which layer owns the rule.

Bad:

```go
func TestFloorGuard(t *testing.T) {
	require.Equal(t, minTokens, enforceFloor(1))
}
```

Good:

```go
func TestHandlerAppliesFloor(t *testing.T) {
	rec := httptest.NewRecorder()
	newHandler(testDeps).ServeHTTP(rec, requestWithMaxTokens(1))
	require.Equal(t, minTokens, upstreamSeen(t).MaxTokens)
}
```

Enforced by: the review skills (callers are traced); review.

## 4. Configuration

An operator learns a setting from its name and from the document next to its neighbours. A name or default that surprises them is a defect even when the code is right.

### 4.1 A boolean environment switch is named `_ENABLED`

A boolean environment variable MUST be named `..._ENABLED`, and a feature that is on by default MUST be turned off with `false`. A name MUST NOT end in `_DISABLED`. A rename covers the variable, the Go field, the helper and every admin or JSON key together, and the zero value MUST be checked at every struct literal.

Why: a negative switch makes the on-state a double negative, and the default inverts silently if one place keeps the old sense. A half rename leaves two names for one behaviour.

Bad:

```go
type settings struct {
	HostPingDisabled bool
}

func loadSettings() settings {
	return settings{HostPingDisabled: os.Getenv("GATEWAY_HOST_PING_DISABLED") == "true"}
}
```

Good:

```go
type settings struct {
	HostPingEnabled bool
}

func loadSettings() settings {
	return settings{HostPingEnabled: os.Getenv("GATEWAY_HOST_PING_ENABLED") != "false"}
}
```

Enforced by: the review skills; `git grep -E '[A-Z0-9_]+_DISABLED\b'` on the diff.

### 4.2 A released variable is renamed only through a compatibility path

An environment variable or setting that has shipped MUST NOT be renamed outright. The code MUST accept both names for at least one release, the new name wins when both are set, and the old name is logged as deprecated and documented as such. A name that was never released MAY be renamed directly.

Why: an operator who set the old name keeps running with it. A plain rename flips the behaviour for exactly those operators, for example switching a loop back on for every host that had turned it off.

Bad:

```go
func hostPingEnabled() bool {
	return os.Getenv("GATEWAY_HOST_PING_ENABLED") != "false"
}
```

Good:

```go
func hostPingEnabled() bool {
	if v, ok := os.LookupEnv("GATEWAY_HOST_PING_ENABLED"); ok {
		return v != "false"
	}
	if v, ok := os.LookupEnv("GATEWAY_HOST_PING_DISABLED"); ok {
		slog.Warn("GATEWAY_HOST_PING_DISABLED is deprecated, use GATEWAY_HOST_PING_ENABLED")
		return v != "true"
	}
	return true
}
```

Enforced by: review.

### 4.3 A default and a clamp are written once

Each setting MUST have one compiled default and one clamp, in one place, and every consumer MUST read the normalised value. A setting whose zero is meaningful MUST say so in its type, and a setting that cannot work below a lower bound MUST be clamped to it.

Why: a default written in three places drifts. The copies disagree after the next edit and one component runs with a value no other component believes.

Bad:

```go
func stallTimeout(cfg settings) time.Duration {
	if cfg.StallTimeout == 0 {
		return 30 * time.Second
	}
	return cfg.StallTimeout
}
```

Good:

```go
func normalize(cfg settings) settings {
	if cfg.StallTimeout == 0 {
		cfg.StallTimeout = defaultStallTimeout
	}
	cfg.SignEveryTokens = max(cfg.SignEveryTokens, minSignEveryTokens)
	return cfg
}
```

Enforced by: review.

### 4.4 A new setting is documented where its neighbours are

A pull request that adds an environment variable, setting, metric, log line or behaviour MUST document it in the same pull request, in the document where the settings next to it are described, with name, default, unit and effect. Every changed sentence MUST be true against the code at the tip of the pull request.

Why: an operator finds a setting by reading the table that holds its neighbours. A setting that exists only in code is invisible, and a number left stale in a doc contradicts the code it describes.

Bad:

```markdown
The gateway reads its settings from the environment.
```

Good:

```markdown
| `GATEWAY_STALL_TIMEOUT` | `30s` | Silence from a host stream after which the request is retried on another host. |
```

Enforced by: the review skills (a neighbouring setting is grepped in the docs); review.

### 4.5 A setting names the situation that needs it

A new setting MUST name in the pull request the operator situation that needs a value other than the default. Without one, the value MUST be a named constant.

Why: every setting is a surface to document, test and keep compatible. A knob nobody sets, or one set while its siblings are left alone, is cost with no user.

Bad:

```go
jitter := time.Duration(envInt("GATEWAY_RETRY_JITTER_PERCENT", 10)) * time.Second / 100
```

Good:

```go
const retryJitterPercent = 10
```

Enforced by: review.

## 5. Concurrency and lifecycle

A component that starts work owns stopping it, and a state that must outlive the process is saved before anyone is told it is safe.

### 5.1 A goroutine has an owner and a context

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

### 5.2 State is written before the waiter is woken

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

### 5.3 A lock covers every access and no outbound call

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

### 5.4 State that must survive a restart is saved before it is acknowledged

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

### 5.5 State needed by a later step is kept until that step has run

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

### 5.6 A buffer scanned on every append scans only the new bytes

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

### 5.7 A wait has a fixed bound and says what it waited for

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

## 6. Errors and logging

An error is information for a caller who must decide what to do. It is returned, classified by a value the caller can test, and never replaced by an empty result.

### 6.1 Errors are wrapped and classified by value, not by text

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

### 6.2 An error is returned or logged, never dropped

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

### 6.3 A failure to restore state at startup is surfaced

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

### 6.4 A final failure is not retried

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

### 6.5 A failing primary path still runs the fallback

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

### 6.6 A log-once guard is keyed by every input that changes the output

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

## 7. Pagination and storage

A listing is a contract with a caller who loops until it is told there is no more. The loop must end, and one page must cost one page of work.

### 7.1 A next cursor is returned only when another item exists

A paged query MUST fetch one more row than the page size and MUST return a next cursor only when that extra row exists. It MUST NOT derive "there is more" from a full page.

Why: a last page that is exactly full is indistinguishable from a middle page, so a caller that follows the cursor requests an empty extra page, and a caller that treats an empty page as an error fails on valid data.

Bad:

```go
func listPage(rows []row, limit int) (page []row, next string) {
	if len(rows) == limit {
		next = encodeCursor(rows[len(rows)-1])
	}
	return rows, next
}
```

Good:

```go
func listPage(rows []row, limit int) (page []row, next string) {
	if len(rows) > limit {
		rows = rows[:limit]
		next = encodeCursor(rows[len(rows)-1])
	}
	return rows, next
}
```

Enforced by: review; a test with a row count that is an exact multiple of the page size.

### 7.2 A page size is clamped on the server

A paged endpoint MUST apply a default when the page size is absent or zero and MUST clamp it to a maximum. A requested size MUST NOT be used as given.

Why: a caller that asks for the maximum integer makes the server build one response from the whole store. The claim "a limit exists" is only as good as the line that clamps it.

Bad:

```go
func pageSize(requested uint64) uint64 {
	return requested
}
```

Good:

```go
func pageSize(requested uint64) uint64 {
	if requested == 0 {
		return defaultPageSize
	}
	return min(requested, maxPageSize)
}
```

Enforced by: review.

### 7.3 A page is cut in the store, not after loading everything

A paged or filtered endpoint MUST cut the page in the store query. It MUST NOT load every match into memory, sort it and then slice.

Why: the cost of a request then grows with the stored data and not with the page, which turns a cheap listing into a way to exhaust the node, and it does so on a path anyone can call.

Bad:

```go
func (s *store) list(offset, limit int) []record {
	all := s.loadAll()
	sort.Slice(all, func(i, j int) bool { return all[i].ID < all[j].ID })
	return all[offset:min(offset+limit, len(all))]
}
```

Good:

```go
func (s *store) list(afterID uint64, limit int) ([]record, error) {
	return s.db.QueryRecords("id > ? ORDER BY id LIMIT ?", afterID, limit)
}
```

Enforced by: the review skills; review.

## 8. Layer boundaries

Each layer has one job: the shared protocol package defines the rules that hosts, verifiers and the chain judge, the gateway runs requests, the host daemon serves them and the chain module settles them. A rule has one home.

### 8.1 A protocol rule has one copy, in the shared protocol package

A rule that a host, a verifier or the chain judges MUST live in the protocol package shared by the gateway and hosts, and the gateway MUST call it. It MUST NOT be written again in the gateway.

Why: two copies drift. The gateway then accepts what the host refuses, or signs what the chain does not verify, and the first sign of it is a rejected settlement.

Bad:

```go
func quorumReached(votes, group int) bool {
	return votes*2 > group
}
```

Good:

```go
func quorumReached(votes, group int) bool {
	return rules.QuorumReached(votes, group)
}
```

Enforced by: the review skills; review.

### 8.2 The shared protocol package imports no runtime

The protocol package MUST NOT import gateway runtime code, a server, a database or a client. Each of its packages MUST state which layers may import it, and a host binary MUST NOT depend on gateway-only code.

Why: a rule package that imports a runtime drags that runtime into every binary that verifies the rule, and a cycle forces someone to copy the rule instead.

Bad:

```go
package rules

import "example.org/gateway/runtime"

func Verify(msg Message) error {
	return runtime.Chain().Verify(msg)
}
```

Good:

```go
package rules

func Verify(msg Message, params Params) error {
	return verifyAgainst(msg, params)
}
```

Enforced by: the review skills (a dependency check over every binary a host runs); review.

### 8.3 A change for one layer does not edit code another layer's binary runs

A change made for the gateway MUST NOT alter code a host binary runs, and the author MUST prove it from the dependency list and the callers. The exception is a defect that loses money, which is reported and fixed in its own change.

Why: a gateway change that edits shared code ships to every host in the next release, with the gateway's tests as the only evidence that it is safe there.

Bad:

```bash
git diff --stat base..HEAD
# the gateway change also edits the shared state machine
```

Good:

```bash
go list -deps ./hosttool | grep -c changedpkg
# prints 0 for every package the change edited
```

Enforced by: the review skills; review.

### 8.4 A move into a shared package is checked per consumer, field by field

A change that moves constants, defaults or an encoder into a shared package MUST compare every moved item with what each consumer did before, one row per item per consumer, and MUST include a fixture with every field non-zero. "Matches the base" for one consumer is not a pass for the other.

Why: a shared default silently replaces a consumer's own, and an encoder that handles six of eight fields passes any test that never sets the other two. Both ship green.

Bad:

```go
const MaxRetainedBytes = 64 << 10
```

Good:

```go
func TestSharedDefaultsMatchEachConsumer(t *testing.T) {
	for _, c := range consumers {
		require.Equal(t, c.baseRetainedBytes, c.resolved().MaxRetainedBytes, c.name)
	}
}
```

Enforced by: the review skills (a per-consumer table is required).

### 8.5 A removal ships with an inventory of what it deletes

A change that deletes a component MUST include an inventory built by command from the tree before the change: environment variables, routes and their response fields, metrics, flags, background loops, persistent state with its migration path, guards on outbound calls, redaction, test behaviours, deploy files and open changes that touch the deleted paths. Each row MUST end as present (where), dropped by design (cite the line) or lost.

Why: reading the code and judging finds the losses a reader thinks of. A deleted component that did something nobody listed is only discovered when production lacks it.

Bad:

```markdown
The old component is removed. Nothing is lost.
```

Good:

```markdown
| Item | Base | Now |
| --- | --- | --- |
| `GATEWAY_HOST_PING_ENABLED` | read at startup | present |
| restore of open escrows at startup | read at startup | lost |
```

Enforced by: the review skills; review.

### 8.6 A quantity has one unit, one name and one default across layers

A quantity that crosses a layer MUST carry its unit in its name and have one definition. A conversion between units MUST be written once, at the boundary.

Why: one layer counts tokens and the next calls the same field chunks. Two defaults for the same intent make hosts sign several times more often than designed once both land.

Bad:

```go
const signEveryTokens = 61

const chunksPerSignature = 13
```

Good:

```go
const signEveryTokens = 61

func chunksPerSignature(tokensPerChunk int) (int, error) {
	if tokensPerChunk <= 0 {
		return 0, errInvalidChunkSize
	}
	return max(1, signEveryTokens/tokensPerChunk), nil
}
```

Enforced by: the review skills; review.

### 8.7 State changes through methods of the type that owns it

A type that owns state MUST change it through its own methods. Another type MUST NOT assign its fields.

Why: an invariant kept by one method (a balance and its journal move together) is broken by the first caller that assigns the field.

Bad:

```go
func (g *gateway) charge(s *session, n uint64) {
	s.escrow.spent += n
}
```

Good:

```go
func (g *gateway) charge(s *session, n uint64) error {
	return s.escrow.Spend(n)
}
```

Enforced by: the review skills; review.

### 8.8 A helper is moved to a common package, not copied around an import cycle

When two packages need one helper, it MUST live in the lowest package both may import. It MUST NOT be copied to avoid an import cycle, and logic MUST sit in the layer that already holds its data.

Why: a copy made to dodge a cycle is a second implementation that nobody remembers to change with the first.

Bad:

```go
package gateway

func clampTokens(n int) int {
	return min(max(n, 1), 4096)
}
```

Good:

```go
package gateway

func clampTokens(n int) int {
	return shared.ClampTokens(n)
}
```

Enforced by: review.

## 9. Naming and magic values

A reader should not need the author to know what a name or a number means.

### 9.1 Names are full words and match the behaviour

Names MUST be full words with no cryptic abbreviations, in tests too. Booleans read as predicates, functions as verbs and collections as plurals. A name MUST be changed in the same change that changes the behaviour it describes.

Why: a name that no longer matches what the function does is trusted over the body. A refusal named for one failure that now covers three misleads every caller.

Bad:

```go
func (s *session) ok(n int) bool {
	return s.cap > n
}
```

Good:

```go
func (s *session) hasCapacityFor(tokens int) bool {
	return s.capacity > tokens
}
```

Enforced by: the review skills.

### 9.2 A number with a meaning is a named constant

A number in production code that carries a meaning MUST be a named constant whose name says what the value means, never `two`, `half` or `divisor`. A division by two that is the arithmetic itself, such as a midpoint, needs no name.

Why: a bare number cannot be searched for, and the same value written in three places is changed in two.

Bad:

```go
if countTokens(prompt) > 8192 {
	return errPromptTooLong
}
```

Good:

```go
const maxPromptTokens = 8192

if countTokens(prompt) > maxPromptTokens {
	return errPromptTooLong
}
```

Enforced by: `golangci-lint run --default=none --enable=mnd --tests=false --new-from-rev=<base>` locally; the review skills.

### 9.3 An empty string or a zero is not a sentinel

A bare `""` or `0` that means "none" or "unknown" on a named type MUST be replaced by a named constant declared with the type's other values, and used at every return and comparison.

Why: `return ""` hides a third state that the type does not name, and a comparison with `== ""` in one place and `== unknownModel` in another disagree about it.

Bad:

```go
func modelOf(id string) string {
	if !known(id) {
		return ""
	}
	return lookup(id)
}
```

Good:

```go
type modelName string

const modelUnknown modelName = "unknown"

func modelOf(id string) modelName {
	if !known(id) {
		return modelUnknown
	}
	return modelName(lookup(id))
}
```

Enforced by: the review skills.

### 9.4 Wire strings and enums live in one place, grouped

Wire strings and typed enums MUST be declared in one vocabulary file of the package. Adjacent top-level `const` and `var` declarations MUST form one block each.

Why: a wire string scattered over files is changed in one of them. A reader who needs every value a field can take has one place to look.

Bad:

```go
const reasonBusy = "busy"

var errBusy = errors.New("busy")

const reasonGone = "gone"
```

Good:

```go
const (
	reasonBusy = "busy"
	reasonGone = "gone"
)
```

Enforced by: the review skills.

### 9.5 A production file stays under 500 lines

A production file MUST NOT grow past 500 lines and MUST NOT take a new responsibility once it is over. A test file MAY be longer. Splitting an existing long file is a change of its own.

Why: a file past that size has several reasons to change, and every pull request touching it collides with the others.

Bad:

```bash
wc -l feature.go
# 1420 feature.go, and the change adds another handler to it
```

Good:

```bash
wc -l feature.go feature_retry.go
# 310 feature.go, 190 feature_retry.go
```

Enforced by: the review skills; `wc -l` on the touched files.

## 10. Comments and docs

A comment and a doc are claims about the code. They are read more often than they are updated, so each one must be short, true and in the right place.

### 10.1 A comment states a contract or a local reason in one to three lines

A comment MUST state a contract or a non-obvious local reason in one to three lines, and a doc comment on an exported identifier SHOULD start with the identifier's name. A comment MUST NOT narrate history ("previously", "now", "fix for"). Design reasoning goes to a design document, and the code points to it with one `See <document>.` line.

Why: history is already in the commit log, and an essay about the design drifts from the code that moved under it.

Bad:

```go
// Previously this retried forever. Now it gives up after the budget, as agreed
// in the review, because hosts that never answer kept the loop alive and the
// nonce reserved for the whole epoch.
func (b *broadcaster) Settle(ctx context.Context) error
```

Good:

```go
// Settle broadcasts the settlement and returns when it is committed or the attempt budget is spent.
func (b *broadcaster) Settle(ctx context.Context) error
```

Enforced by: the review skills.

### 10.2 Comments stay out of blocks and off unexported names

A comment MUST NOT sit inside a `const (...)` or `var (...)` block; one comment before the block, or none. A comment on an unexported identifier or field SHOULD NOT restate its name. A comment that names a security reason stays next to the code it guards.

Why: a comment in a block drifts from its line when the block is edited, and a comment that restates a name is noise a reader learns to skip.

Bad:

```go
const (
	// maxFrameBytes is the largest frame.
	maxFrameBytes = 1 << 20
	// minFrameBytes is the smallest frame.
	minFrameBytes = 1
)
```

Good:

```go
// Frame size bounds, in bytes.
const (
	maxFrameBytes = 1 << 20
	minFrameBytes = 1
)
```

Enforced by: the review skills.

### 10.3 A comment, a doc and a description are claims verified against the code

Every sentence in a comment, a document or a pull request description MUST be true against the code at the tip of the pull request, and MUST be checked, not assumed. A number, a default, a table row or a named behaviour that the change made stale MUST be fixed in the same change.

Why: a reviewer trusts a comment that says a failure is logged and stops looking. A description that promises a limit the code lacks gets merged as if the limit existed.

Bad:

```go
func (s *store) save(rec record) {
	if err := s.db.Put(rec); err != nil {
		// logged in production
		return
	}
}
```

Good:

```go
func (s *store) save(rec record) error {
	if err := s.db.Put(rec); err != nil {
		return fmt.Errorf("save record: %w", err)
	}
	return nil
}
```

Enforced by: the review skills (every changed doc sentence is checked against the code); review.

### 10.4 Markdown is one line per paragraph and carries no run numbers

A paragraph in a Markdown document MUST be one physical line, never wrapped at a column. A document MUST NOT carry run numbers, job identifiers or dates of an event; it states what is true now.

Why: a wrapped paragraph turns a one-word edit into a diff of the whole paragraph. A run number is a fact about one afternoon and is wrong the day after.

Bad:

```markdown
The gateway retries a refused request on the next host and
gives up after three attempts (measured in run 12).
```

Good:

```markdown
The gateway retries a refused request on the next host and gives up after three attempts.
```

Enforced by: the review skills.

## 11. Tests

A test earns its place by failing when the code is wrong, quickly and without depending on the machine it runs on.

### 11.1 A test carries a Test flow block and reads as behaviour

Each test MUST have one comment directly above it, `// Test flow:` followed by numbered steps, a name that reads as behaviour, and a control case where one makes sense. A test file MUST NOT carry other comments.

Why: a reader sees what the test claims before reading its body, and a test with no control case cannot tell a working guard from one that always refuses.

Bad:

```go
func TestSettle(t *testing.T) {
	require.NoError(t, settleFixture(t))
}
```

Good:

```go
// Test flow:
// 1. Open an escrow with two hosts.
// 2. Settle with one host silent.
// 3. Expect the silent host's share to be refunded.
func TestSettleRefundsSilentHost(t *testing.T) {
	require.Equal(t, uint64(50), settleWithSilentHost(t).Refund)
}
```

Enforced by: the review skills.

### 11.2 A test never waits in real time

A test MUST NOT call `time.Sleep`, wait on a real timer or ticker, or poll in a loop, unless elapsed real time is the thing under test. Code that depends on time MUST take an injected clock or interval, and the test MUST push the event itself and assert at once; a fake clock runs the callbacks that fall due inside `Advance`. One shared fake clock MUST serve every test of a package.

Why: a sleep is either too short and flaky or long enough to slow the suite, and it hides the order of events it was meant to prove. A copy of the fake clock in each test file diverges.

Bad:

```go
func TestPollerPolls(t *testing.T) {
	p := newPoller(100 * time.Millisecond)
	go p.run(context.Background())
	time.Sleep(250 * time.Millisecond)
	require.GreaterOrEqual(t, p.polls(), 2)
}
```

Good:

```go
func TestPollerPollsEveryInterval(t *testing.T) {
	clock := newFakeClock()
	p := newPoller(clock, time.Second)
	p.start()
	clock.Advance(2 * time.Second)
	require.Equal(t, 2, p.polls())
}
```

Enforced by: the review skills; review. A sleeping test in a file you touch is converted in the same change when that is small, and in its own pull request otherwise (see [Existing code](#existing-code)).

### 11.3 A test fails when the code is wrong

A test MUST reach the code under test through the path production takes, and MUST fail if that code is wrong. A test that builds the bad state by hand and asserts that the new branch fires is a restatement of the change and MUST NOT be accepted as evidence. Where a claim matters, the author MUST show it by mutating the code and watching the test fail.

Why: a test written for a fix fails without the fix by construction. It proves nothing about whether production can reach the branch, so wrong merges pass on green tests.

Bad:

```go
func TestQuarantineFires(t *testing.T) {
	s := newSession()
	s.state = stateBroken
	require.True(t, s.shouldQuarantine())
}
```

Good:

```go
func TestThreeMissesQuarantineHost(t *testing.T) {
	s := newSession()
	for i := 0; i < missesBeforeQuarantine; i++ {
		s.recordMiss("host-a")
	}
	require.True(t, s.isQuarantined("host-a"))
}
```

Enforced by: the review skills (each new test is classified production-path or tautological).

### 11.4 A fake applies the rules of what it replaces

A fake chain, host or clock MUST apply the same resolution rules as the real one: fee resolution, defaults, version selection, error classification. A fake that skips a rule MUST NOT be used to test a path that depends on it.

Why: a fake that returns parameters without resolving fees leaves the fee path untested end to end, and the test passes for a state the real chain cannot produce.

Bad:

```go
func (f *fakeChain) Escrow(id uint64) escrowInfo {
	return f.escrows[id]
}
```

Good:

```go
func (f *fakeChain) Escrow(id uint64) escrowInfo {
	return resolveFees(f.escrows[id], f.params)
}
```

Enforced by: the review skills.

### 11.5 A test asserts behaviour, not implementation

A test MUST assert what a caller can observe: returned values, state, emitted bytes. It MUST NOT assert which private helper ran or in what order unless that order is the contract.

Why: a test tied to the implementation fails on every refactor and passes when behaviour is wrong in a way the mock does not see.

Bad:

```go
func TestSettleCallsBroadcastOnce(t *testing.T) {
	b := &fakeBroadcaster{}
	settle(b, testMsg)
	require.Equal(t, 1, b.calls)
}
```

Good:

```go
func TestSettleCommitsTheMessage(t *testing.T) {
	chain := newFakeChain()
	require.NoError(t, settle(chain, testMsg))
	require.True(t, chain.committed(testMsg.ID))
}
```

Enforced by: the review skills.

### 11.6 A test is deterministic and fast

A test MUST NOT use the network, an agent binary, a real build or a shared directory, and SHOULD finish in well under a second. A test that needs a long input MUST measure the algorithm, not wait for it.

Why: a test that depends on the machine fails on some machines, and a test that takes seconds is skipped by the people who should run it.

Bad:

```go
func TestFetchesParams(t *testing.T) {
	resp, err := http.Get("http://chain.example.org/params")
	require.NoError(t, err)
	require.Equal(t, 200, resp.StatusCode)
}
```

Good:

```go
func TestFetchesParams(t *testing.T) {
	srv := httptest.NewServer(paramsHandler(testParams))
	defer srv.Close()
	got, err := fetchParams(srv.URL)
	require.NoError(t, err)
	require.Equal(t, testParams, got)
}
```

Enforced by: the review skills; review.

## 12. Commits and pull requests

A pull request is read by someone who must decide whether it is needed, whether it is right and whether it can be undone.

### 12.1 A change names the production trigger that needs it

A pull request that fixes a defect or adds a mechanism MUST name the concrete sequence that reaches the problem (an operator configuration a default or a runbook produces, a chain event, client behaviour, a restart, a load), how likely it is, and what the operator or user sees without the change. A test that fails on the base and passes on the branch is not that evidence.

Why: a fix with no trigger is code and tests to maintain for a case nobody produces, and it is merged because its own tests are green.

Bad:

```markdown
Adds a guard for a negative balance. The new test fails on main and passes here.
```

Good:

```markdown
With the default fee and a group of one, a refund after the last nonce leaves the escrow at zero and the next create is refused. Operators see "escrow empty" in the gateway log. Any fresh chain in normal use reaches it.
```

Enforced by: the review skills (a necessity verdict comes before a merge verdict); review.

### 12.2 One commit per problem area

A pull request MUST hold one commit per problem area it solves, not one per sub-fix. Follow-up and CI fixes MUST be folded into the commit of their area, and each area commit MUST carry its own tests.

Why: a long run of small commits for a few problems makes each fix read as a crutch and leaves the history unbisectable.

Bad:

```text
fix escrow rounding
fix escrow rounding again
fix burn nonce
address review
fix timeout test
```

Good:

```text
fix(escrow): conserve the remainder when splitting fees
fix(burn): charge the nonce only when work is dispatched
fix(timeout): vote a refusal before dropping its payload
```

Enforced by: review.

### 12.3 A change is the smallest one that does the job

A change MUST NOT add an unrequested option, an abstraction with one caller, a configuration knob, or handling for a case that cannot occur. Adjacent code, comments and formatting that the change does not need MUST be left alone, and only what the change itself orphaned is removed.

Why: every added surface is a cost to test, document and keep compatible, and an edit to adjacent code hides the real change in the diff.

Bad:

```go
type feeOption func(*feeConfig)

func withRounding(mode roundingMode) feeOption {
	return func(c *feeConfig) { c.rounding = mode }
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

Enforced by: the review skills; review.

### 12.4 Unrelated work goes in its own pull request

A change whose only purpose is style (splitting a file, rewriting sleeping tests, running `gofmt` over a file with a long diff, moving constants) MUST be its own pull request and MUST change no behaviour. A feature MUST NOT carry a new preflight call, an end-to-end test or reporting plumbing that does not serve it.

Why: bundled work lengthens review and hides defects in the part that matters. A pure move is read as a move only when it contains nothing else.

Bad:

```text
feat(gateway): retry on refusal, plus settlement preflight, reporting table and file split
```

Good:

```text
feat(gateway): retry a refused request on the next host
refactor(gateway): split the retry code into its own file
```

Enforced by: the review skills; review.

### 12.5 A commit message is a subject and one or two sentences

A commit message MUST be a conventional-prefix subject consistent with recent history and at most two sentences of body. A paragraph in a message or a Markdown document MUST be one physical line, and a comment MUST NOT be wrapped at a column width: a comment of several lines has one thought per line.

Why: the fuller description belongs in the pull request. A long message is read by nobody, and a hard-wrapped one produces noisy diffs when edited.

Bad:

```text
Fixed some things in the gateway
that were wrong with how retries work and also
tidied a few names
```

Good:

```text
fix(gateway): stop retrying a rejected settlement

A committed rejection is final, so the broadcaster returns it instead of resending on every tick.
```

Enforced by: the review skills (`git log --oneline` of the touched packages); review.

## Existing code

The code base does not follow this guide everywhere. The rules bind new and changed code, and they do not ask anyone to clean up code they did not touch.

1. **New and changed code follows the guide.** A line you add or change meets the rules. Run lint on those lines only: `golangci-lint run --new-from-rev=<base> ./...` reports an issue only on a line the pull request changed, so touching an old file does not make you answer for the rest of it.
2. **A violation in a function or file already in your diff MAY be fixed in passing when the fix is small.** If the fix touches lines that have nothing to do with the pull request, do not make it.
3. **A change whose only purpose is style is its own pull request** (rule 12.4). Its description says it changes no behaviour, so a reviewer can read it as a move.
4. **A released environment variable is never renamed without a compatibility path** (rule 4.2). An existing `_DISABLED` name keeps its name until one exists.
5. **A neighbour's violation is not a reason to add one.** A new `_DISABLED` variable, a new sleeping test or a new responsibility in a file over 500 lines is a new violation whatever the code around it does.
6. **A violation you may not fix is reported**, in the pull request or in an issue, with where it is.

Commands that measure violations. The `git` commands run from the repository root, and each `golangci-lint` command runs in the directory of every Go module the branch touches, because the repository holds several modules. Generated files (`*.pb.go`, `*.pb.gw.go`, `*.pulsar.go`) are excluded:

```bash
# production Go files over 500 lines
git ls-files '*.go' | grep -v '_test\.go$' | grep -vE '\.pb(\.gw)?\.go$|\.pulsar\.go$' | xargs wc -l | awk '$2!="total" && $1>500' | wc -l

# time.Sleep calls in test files, per file
git grep -c 'time\.Sleep(' -- '*_test.go'

# environment variables named _DISABLED in production code
git grep -ohE '\b[A-Z][A-Z0-9_]*_DISABLED\b' -- '*.go' ':!*_test.go' | sort -u

# files gofmt would change
git ls-files '*.go' | grep -vE '\.pb(\.gw)?\.go$|\.pulsar\.go$' | xargs gofmt -l | wc -l

# issues on the lines a branch changed
golangci-lint run --new-from-rev=<base> ./...

# magic numbers on the lines a branch changed
golangci-lint run --default=none --enable=mnd --tests=false --new-from-rev=<base> ./...
```

## Reviewer checklist

Run these on a diff, one line per check. A breach is a finding with the rule it breaks. A check that the diff does not reach is answered with the evidence that it is not reached, never skipped.

**[1. Protocol and wire compatibility](#1-protocol-and-wire-compatibility)**

- Does the diff touch signed or hashed bytes, a message definition or a domain tag? If so, build the old bytes from one fixture at the base and at the head and compare them byte for byte (1.1).
- Is every field the diff adds inside the signed bytes, read by the chain, and set non-zero in the fixture (1.2)?
- Is any signed encoding built from map iteration or unsorted keys (1.3)?
- Does host or gateway code keep an arm for an older protocol major (1.4)?
- For each chain parameter read, what does an absent or zero value mean, and do all hosts of a group read it from the escrow (1.5)?
- Is every added field copied at every hop in both directions (1.6)?
- Do the live path and every replay or stored path emit the same bytes and enforce the same rules (1.7)?
- Is an unknown version resolved in one place (1.8), and does a pre-check use the chain's rule (1.9)?

**[2. Money and accounting](#2-money-and-accounting)**

- Is each term of a conservation equation computed independently (2.1)?
- Does each sum, product and division on an amount check overflow, assign the remainder and define zero (2.2)?
- For each new skip, throttle, pause, retry or timeout branch: what happens to the nonce, who pays the fee, which host is charged, what does the user wait (2.3)?
- Does a load limit pace work and never drop accounted work (2.4)?
- Is a request guard applied before charging, verified on the response and applied once (2.5)?
- Does a claimed saving act before the cost is committed (2.6)?

**[3. Limits and back-pressure](#3-limits-and-back-pressure)**

- For a replaced limit, is there a per-model table of the old and new ceiling and a test that pins it (3.1)?
- For each limit, are burst and sustained stated per layer, and which layer refuses first (3.2)?
- Is each peer, environment or chain value bounded before it sizes anything or enters arithmetic (3.3)?
- Can caller input only narrow an operator limit (3.4)?
- Does each performance parameter come with a measurement (3.5), and was every threshold that depends on a cadence re-derived (3.6)?
- Does each new guard have a caller on the live path and a test that enters there (3.7)?

**[4. Configuration](#4-configuration)**

- Does any variable end in `_DISABLED`, and was a rename done in the variable, the field and the JSON key together (4.1)?
- Was a released name renamed without a compatibility path (4.2)?
- Is each default and clamp written once (4.3)?
- Is each new setting documented next to its neighbours, and does every changed doc sentence match the code (4.4)?
- Does each new setting name the situation that needs it (4.5)?

**[5. Concurrency and lifecycle](#5-concurrency-and-lifecycle)**

- Does each goroutine have an owner and a context from its caller (5.1)?
- For each wake, is everything the waiter reads written before it (5.2)?
- Is shared state accessed under one lock that is not held across a call (5.3)?
- Is state persisted before it is acknowledged, and does an old store load in the new binary (5.4)?
- Is anything forgotten before the step that needs it (5.5)?
- Is any buffer rescanned on every append or any window slot overwritten early (5.6)?
- Does each wait have a named bound and a message (5.7)?

**[6. Errors and logging](#6-errors-and-logging)**

- Are errors wrapped with `%w` and classified by value, not by text (6.1), and is none dropped (6.2)?
- Is a failure to restore state at startup surfaced (6.3), and is a final failure never retried (6.4)?
- Does the fallback still run when the primary path fails (6.5)?
- Is each log-once or memo key complete (6.6)?

**[7. Pagination and storage](#7-pagination-and-storage)**

- Is a next cursor returned only when another item exists (7.1)?
- Is the page size defaulted and clamped (7.2) and the page cut in the store (7.3)?

**[8. Layer boundaries](#8-layer-boundaries)**

- Is each protocol rule defined once in the shared protocol package (8.1), and does that package import no runtime (8.2)?
- Does a change for one layer leave code another layer's binary runs untouched (8.3)?
- For a move into a shared package, is there a per-consumer, per-field table (8.4)?
- For a removal, is there an inventory with every row present, dropped by design or lost (8.5)?
- Does each quantity carry one unit, one name and one default (8.6), and does state change through its owner's methods (8.7)?
- Was a helper copied around an import cycle (8.8)?

**[9. Naming and magic values](#9-naming-and-magic-values)**

- Do names match behaviour (9.1), and is each meaningful number a named constant (9.2)?
- Is any `""` or `0` used as a sentinel (9.3)?
- Are wire strings and enums in the vocabulary file and declarations grouped (9.4)?
- Does any production file pass 500 lines (9.5)?

**[10. Comments and docs](#10-comments-and-docs)**

- Does each comment state a contract or a local reason, with no history (10.1)?
- Is any comment inside a const or var block or on an unexported name (10.2)?
- Is every comment, doc and description sentence true against the code (10.3)?
- Are Markdown paragraphs one line each, with no run numbers (10.4)?

**[11. Tests](#11-tests)**

- Does each test have a Test flow block and a behaviour name (11.1)?
- Is there any real sleep, timer, ticker or polling loop (11.2)?
- Would each test fail if the code were wrong, and does it enter through the production path (11.3)?
- Do the fakes apply the real rules (11.4)? Do tests assert behaviour (11.5)? Are they deterministic and fast (11.6)?

**[12. Commits and pull requests](#12-commits-and-pull-requests)**

- Does the description name a production trigger, its likelihood and what is seen without the change (12.1)?
- One commit per problem area (12.2), smallest change (12.3), unrelated work split out (12.4), message in the right shape (12.5)?
- Do `gofmt -l` on the changed files and `golangci-lint run --new-from-rev=<base> ./...` in each touched module print nothing?
