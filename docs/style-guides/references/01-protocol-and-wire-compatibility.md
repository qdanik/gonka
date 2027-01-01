# 1. Protocol and wire compatibility

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

Everything a host signs, hashes or sends to the chain or to another host is a contract with parties running other binaries. A change here is judged by what an old party computes from the new bytes, never by whether the new code agrees with itself.

## 1.1 Signed bytes of an existing message are byte-identical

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

## 1.2 A new field is signed and read by every verifier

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

## 1.3 Encoding for signing is deterministic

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

## 1.4 Only the chain branches on a protocol version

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

## 1.5 A chain parameter has a defined value when it is absent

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

## 1.6 A field is copied at every hop, in both directions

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

## 1.7 Every path that accepts an artifact enforces the same rules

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

## 1.8 An unknown version selects nothing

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

## 1.9 A pre-check applies the rule the chain applies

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
