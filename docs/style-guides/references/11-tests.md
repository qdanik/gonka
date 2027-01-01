# 11. Tests

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

A test earns its place by failing when the code is wrong, quickly and without depending on the machine it runs on.

## 11.1 A test carries a Test flow block and reads as behaviour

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

## 11.2 A test never waits in real time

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

Enforced by: the review skills; review. A sleeping test in a file you touch is converted in the same change when that is small, and in its own pull request otherwise (see [Existing code](../STYLE_GUIDE.md#existing-code)).

## 11.3 A test fails when the code is wrong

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

## 11.4 A fake applies the rules of what it replaces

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

## 11.5 A test asserts behaviour, not implementation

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

## 11.6 A test is deterministic and fast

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
