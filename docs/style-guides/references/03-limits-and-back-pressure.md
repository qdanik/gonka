# 3. Limits and back-pressure

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

A limit is a promise about what a layer will accept. It is checked against what the layers around it accept, for every size of model and group, and under bursts as well as steady load.

## 3.1 A limit that replaces another is compared with the old ceiling per model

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

## 3.2 A limit is checked as burst plus sustained at every layer it crosses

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

## 3.3 A value from another party is bounded before it sizes anything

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

## 3.4 Caller input only narrows what the operator allows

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

## 3.5 A performance parameter comes with a measurement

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

## 3.6 A threshold derived from a cadence is re-derived when the cadence changes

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

## 3.7 A guard has a caller on the live path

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
