# Gonka Go Style Guide

This guide is the code style for the Go code in this repository: `inference-chain`, `decentralized-api`, `devshard` (including `devshard/cmd/gateway`) and `common`. It follows the form of the [Uber Go Style Guide](https://github.com/uber-go/guide/blob/master/style.md): one section per rule, each with the rule, the reason, a Bad and Good pair and the way the rule is enforced. `mlnode` (Python) and `testermint` (Kotlin) keep the conventions of their own languages and are not covered here.

The words MUST, SHOULD and MAY are used as in [RFC 2119](https://www.rfc-editor.org/rfc/rfc2119). A MUST is a rule a reviewer blocks a pull request on; a SHOULD is a rule you break only with a reason you can state in the pull request; a MAY is a choice.

How the guide fits with the tools:

- `gofmt` decides formatting. Nothing in this guide overrides it.
- `golangci-lint` checks what a linter can check. Run it on the lines you changed (`--new-from-rev=<base>`), because the existing code does not pass every linter. At commit 92cde294f the only lint in CI is `.github/workflows/dont_panic.yml`: it runs `golangci-lint` with `inference-chain/.golangci.yml` over the whole `inference-chain` module, not only over changed lines, on pull requests that touch `inference-chain/` and on pushes to `main` and `upgrade-v**`, and it forbids `panic` and `Must*` in consensus code. The other linters named below are run by the author locally and by the reviewer until a workflow runs them for every pull request.
- Review covers the rest. A rule marked "Enforced by: review" has no tool behind it.
- Examples marked "Source" are real code at commit 92cde294f. Examples marked "adapted" are real code cut down or renamed to show one point.

Rules about consensus determinism, bounded queues, pinned versions, generated code and secrets are not style and live in `AGENTS.md`.

## Table of contents

- [Comments](#comments)
- [Named constants](#named-constants)
- [Names](#names)
- [Environment switches](#environment-switches)
- [Test flow](#test-flow)
- [Time in tests](#time-in-tests)
- [Test behaviour, not implementation](#test-behaviour-not-implementation)
- [File size](#file-size)
- [Errors](#errors)
- [Formatting and imports](#formatting-and-imports)
- [Existing code](#existing-code)

## Comments

A comment MUST state a contract or a non-obvious local reason, in one to three lines. A doc comment on an exported identifier SHOULD start with the identifier's name, and a function that returns a boolean says "reports whether". Design, background and the reason for a choice go in a doc, and the code points to it with one `// See <path>.` line naming a file that exists. A comment MUST NOT narrate history ("previously", "now", "fix for", the name of a review round); that belongs in the commit message. A new `TODO` SHOULD name a public issue: `TODO(#1234): ...`.

Why: a comment is read every time the code is, and nobody updates it when the code moves. A short contract stays true; an essay about the design drifts, and history is already in `git log`.

Bad: the doc comment mixes the contract, the design and the configuration switch (6 lines):

```go
// mountChainOracle registers GET /block/:height and GET /block/:height/prove
// on the existing public Echo at the root (not under /v1/). Hash-only
// (height, hash, block time, chain id; empty Commit). Prove is 501.
// Live tip is Comet NewBlock, not /block/latest or /block/stream.
// Public /api/block/:height is intentional (proxy GNKAPI rate limit).
// Disabled with DAPI_CHAINORACLE_DISABLED.
func (s *Server) mountChainOracle() {
```

Source: `decentralized-api/internal/server/public/chainoracle.go:40-46`.

Good: a doc comment that starts with the name, states what the type holds and sends the reader to the design:

```go
// ScoringPolicy holds the constants of the short-output scoring rule.
// See devshard/docs/proposals/short-output-validation.md.
type ScoringPolicy struct {
```

Source: `common/validation/scoring.go:13-15`.

Bad: the comment narrates what the code used to do:

```go
// Now access the rest of the event fields as before
```

Source: `decentralized-api/internal/bls/verifier.go:53`.

Good: no comment; the next line says it. When a reason is needed, state the reason and not the sequence of edits:

```go
// A broadcast uses the already-selected transport exactly once; it never retries across transports after an ambiguous error.
```

Source: `common/chain/fallback.go:60-61` (adapted to one line).

Bad: a `TODO` that links a pull request and describes a temporary state:

```go
// TODO: temporary fix until protocol will be updated - https://github.com/gonka-ai/gonka/pull/1763
```

Source: `devshard/cmd/devshardctl/redundancy.go:73`.

Good: the issue number is in the tag and the comment says what removes the TODO (adapted):

```go
// TODO(#1763): drop this once the protocol carries the field.
```

Enforced by: review. You MUST NOT add or rewrite comments in code you did not change; see [Existing code](#existing-code).

## Named constants

A number or string that has a meaning MUST be a named constant whose name says what it means, including the names of environment variables and a bare `""` or `0` that stands for "none" or "unknown". A midpoint's division by 2 needs no name. A constant lives next to the code that uses it, in the one package that owns the rule.

Why: a bare `15` in a call tells the reader nothing and cannot be found by search; two copies of it drift apart when only one is changed.

Bad: the variable name is a string literal at the call site:

```go
switch strings.ToLower(strings.TrimSpace(os.Getenv("DAPI_CHAINORACLE_DISABLED"))) {
```

Source: `decentralized-api/internal/server/public/chainoracle.go:76`.

Good: the names and the defaults are constants, grouped, and the default says its unit:

```go
const (
	hostPingEnvInterval    = "DEVSHARD_GATEWAY_HOST_PING_INTERVAL"
	hostPingEnvTimeout     = "DEVSHARD_GATEWAY_HOST_PING_TIMEOUT"
	hostPingEnvConcurrency = "DEVSHARD_GATEWAY_HOST_PING_CONCURRENCY"

	defaultHostPingInterval    = 15 * time.Second
	defaultHostPingTimeout     = 2 * time.Second
	defaultHostPingConcurrency = 8
)
```

Source: `devshard/cmd/devshardctl/hostping.go:17-27` (the `hostPingEnvDisabled` and `hostPingReconcileInterval` lines of that block are left out; see [Environment switches](#environment-switches)).

Enforced by: golangci-lint `mnd` on changed lines. Run it locally with `golangci-lint run --enable-only=mnd --new-from-rev=<base> ./...` from the module directory. Test files are not checked.

## Names

A name in new code SHOULD be a full word or words that say what the thing is, with no cryptic abbreviation; this holds in tests too. A boolean reads as a predicate, a function as a verb, a collection as a plural. The common Go short names (`ctx`, `err`, `i`, `t`, a receiver of one or two letters) stay.

Why: the reader who has not seen the code sees the name first and the body second.

Bad (adapted): the name says neither what is checked nor what the flag means:

```go
func chk(c *cfg, f bool) bool
```

Good: the predicate says what it reports, and the false case is the default:

```go
func chainOracleDisabled() bool
```

Source: `decentralized-api/internal/server/public/chainoracle.go:75`.

Enforced by: review.

## Environment switches

A new boolean environment variable MUST end in `_ENABLED` and be turned off with `false`. It MUST NOT end in `_DISABLED`. Parse it with the package's existing helper (`readBoolEnv` in `devshard/cmd/devshardctl/main.go:874`) and do not write a new parser.

Why: a `_DISABLED` variable set to `false` is a double negative that operators misread, and a hand-written parser is one more list of accepted values (the one in `chainoracle.go` accepts `1`, `true` and `yes` and treats everything else as off).

Bad:

```go
func chainOracleDisabled() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("DAPI_CHAINORACLE_DISABLED"))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}
```

Source: `decentralized-api/internal/server/public/chainoracle.go:75-82`.

Good:

```go
if !readBoolEnv("DEVSHARD_STATS_ENABLED", true) {
	log.Printf("devshard accounting disabled by DEVSHARD_STATS_ENABLED")
	return nil
}
```

Source: `devshard/cmd/devshardctl/accounting_server.go:23-26`.

Enforced by: review. Existing `_DISABLED` variables keep their names until a compatibility path exists; see [Existing code](#existing-code).

## Test flow

A new Go test SHOULD carry one `// Test flow:` block directly above the test function, with numbered steps that say what the test does, and no other comment inside the test. The steps use the `gofmt` list form (`//  1.`, two spaces).

Why: the reader sees what the test does and what it expects without reading the body, and a test body full of comments says the same things twice. The form is already in use: 284 `// Test flow:` blocks in 90 test files at commit 92cde294f, 43 of those files under `devshard/cmd`.

Bad (adapted): no flow, and the comments narrate the history of the test:

```go
func TestSignatureQuorumConvergence(t *testing.T) {
	// regression for the review round 2 bug
	env, client := startNonStreamingEnv(t)
```

Good:

```go
// Test flow:
//  1. Send several non-streaming chat completion requests through devshardctl.
//  2. Read the signature accumulation status from /v1/debug/signatures.
//  3. Collect signatures for the latest session nonce through
//     /v1/debug/signatures/collect.
//  4. Assert the latest nonce reaches quorum in both collection and status
//     responses.
func TestE2E_ProtocolSignatureQuorumConvergence(t *testing.T) {
```

Source: `devshard/e2e/protocol_test.go:16-23`.

Enforced by: review.

## Time in tests

A new test MUST NOT wait on real time: no `time.Sleep`, real timer, ticker or polling loop. Inject the clock into the code under test, move it in the test and assert at once; where the code under test runs in another goroutine, wait on its own signal (a channel, a `sync.WaitGroup`, a hook in a fake). A new wait in production code that a test needs SHOULD take the clock as a parameter or a `Clock` interface so the test can do this.

Why: a sleeping test is slow, and it is flaky as soon as the machine is loaded, because it asserts after a guess of how long the code takes.

Bad: the test sleeps past a 50 ms lease so the lease expires:

```go
rl := &ValidationRetryLoop{
	leases:   leases,
	leaseTTL: 50 * time.Millisecond,
}

time.Sleep(60 * time.Millisecond)
rl.retryStaleValidationsForEscrow(ctx, "escrow-1")
```

Source: `devshard/cmd/devshardd/session/validation_retry_test.go:464-473` (adapted: three struct fields are left out; the file has 18 sleeps).

Good: the test owns the clock and moves it:

```go
now := time.Unix(1_700_000_000, 0)
c := NewCloseReady(1, cfg)
c.SetClock(func() time.Time { return now })

c.NoteContact(100, 100)
now = now.Add(cfg.IdleTimeout)
armed, _ := c.Armed()
require.False(t, armed, "exactly T_idle has not passed T_idle")
```

Source: `devshard/heightsync/closeready_test.go:12-19` (adapted: the line `cfg := DefaultHeartbeatConfig()` is left out). The same shape with a `now func() time.Time` parameter is in `common/chain/fallback.go:66`, and `devshard/heightsync/repair_budget.go:80` has `SetClock(now, sleep)`.

Enforced by: review. Existing sleeping tests are not a model; see [Existing code](#existing-code).

## Test behaviour, not implementation

A test MUST check observable behaviour and fail when the code is wrong. It MUST NOT be made to pass by weakening an assertion, skipping or deleting the test, or raising a timeout. For a bug fix, the test fails before the fix.

Why: a test that asserts how the code is built breaks on every refactor and proves nothing about the result, and a test that was weakened to pass hides the defect it was written for.

Bad (adapted): the assertion pins an internal call count and not the result:

```go
assert.Equal(t, 3, store.calls)
```

Good: the assertion says what the caller sees, and the message says why it matters:

```go
require.False(t, armed, "exactly T_idle has not passed T_idle")
require.True(t, armed, "silence past T_idle arms")
```

Source: `devshard/heightsync/closeready_test.go:19-23`.

Enforced by: review.

## File size

A new production Go file SHOULD stay under 500 lines. A file that is already over 500 lines MUST NOT get a new responsibility; put it in a new file in the same package. Generated files (`*.pb.go`, `*.pb.gw.go`, `*.pulsar.go`) and tests are not counted.

Why: a file that holds one responsibility can be read in one sitting and reviewed in one diff; the largest files here (`devshard/cmd/devshardctl/redundancy.go`, `devshard/cmd/devshardctl/gateway.go`, `devshard/user/session.go`) are each several thousand lines and cannot.

Bad: a new feature appended to a 5407-line file:

```text
devshard/cmd/devshardctl/redundancy.go   5407 lines
```

Good: a new file next to it in the same package, with the new code and nothing else:

```text
devshard/cmd/devshardctl/rpc_stats.go      493 lines, one concern: RPC statistics
```

Source: `devshard/cmd/devshardctl/redundancy.go`, `devshard/cmd/devshardctl/rpc_stats.go`. Line counts are as of commit 92cde294f.

Enforced by: review. Check a file locally with `wc -l <file>`.

## Errors

An error that crosses a function boundary SHOULD be wrapped with the operation it came from, and a caller that tests for a cause MUST be able to do so with `errors.Is` or `errors.As`. Outside the chain, wrap with `fmt.Errorf("<operation>: %w", err)`. In `inference-chain/x`, wrap with `errorsmod.Wrap` or `errorsmod.Wrapf` and an error registered in the module's `types` package. Do not compare the text of an error.

Why: the log line of a failure far from its cause is the only thing an operator has; "context: cause" names the whole path, and a registered chain error maps to a stable ABCI code.

Bad (adapted): the caller learns that something failed and not what:

```go
seedSig, err := signer.Sign(payload)
if err != nil {
	return nil, err
}
```

Good: the message names the step and the sentinel stays reachable:

```go
return nil, fmt.Errorf("derive seed: %w", err)
```

Source: `devshard/host/host.go:280`. A sentinel wrapped with context is at `devshard/host/host.go:272`: `fmt.Errorf("%w: %s", types.ErrHostNotInGroup, addr)`.

Good (chain):

```go
return nil, errorsmod.Wrapf(types.ErrInvalidSigner, "invalid authority; expected %s, got %s", k.GetAuthority(), req.Authority)
```

Source: `inference-chain/x/bls/keeper/msg_update_params.go:14`.

Enforced by: review. There is no linter behind this: `errcheck` is switched off in `inference-chain/.golangci.yml`, which is why this guide has no rule on unchecked errors.

## Formatting and imports

Every changed Go file MUST be `gofmt`-clean. Imports MUST be grouped with the standard library first, then a blank line, then everything else, as `goimports` writes them.

Why: a formatting diff mixed into a logic diff hides the change; one formatter removes the argument.

Bad (the `gofmt` diff on a real file; the trailing comments are not aligned):

```go
	unixMilliMin int64 = 1_000_000_000_000      // ~2001-09-09
	unixMilliMax int64 = 10_000_000_000_000     // ~2286-11-20
```

Source: `common/probe/parse.go:14-15`.

Good:

```go
	unixMilliMin int64 = 1_000_000_000_000  // ~2001-09-09
	unixMilliMax int64 = 10_000_000_000_000 // ~2286-11-20
```

Good (imports): the standard library first, then the module's own packages:

```go
import (
	"context"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"common/probe"

	"devshard/transport"
)
```

Source: `devshard/cmd/devshardctl/hostping.go:3-15`.

Enforced by: `gofmt -l <changed .go files>` must print nothing; `goimports -l` for the grouping. Review.

## Existing code

The code base does not follow this guide everywhere, and this section says what that means for a pull request. The rules bind new and changed code. They do not ask anyone to clean up code they did not touch.

As of commit 92cde294f the code breaks the rules in these amounts (commands below):

| Rule | Count at 92cde294f |
| --- | --- |
| Production Go files over 500 lines | 134 of 1458 |
| `time.Sleep(` calls in `_test.go` files | 270, in 110 files |
| Boolean environment variables ending in `_DISABLED` | 6 |
| Go files `gofmt -l` would change | 81 of 2735 |

Commands, run from the repository root with `92cde294f` checked out. Generated files (`*.pb.go`, `*.pb.gw.go`, `*.pulsar.go`) are excluded:

```bash
# production Go files over 500 lines
git ls-files '*.go' | grep -v '_test\.go$' | grep -vE '\.pb(\.gw)?\.go$|\.pulsar\.go$' | xargs wc -l | awk '$2!="total" && $1>500' | wc -l

# time.Sleep calls in tests: total calls, files
git grep -c 'time\.Sleep(' 92cde294f -- '*_test.go' | awk -F: '{s+=$NF} END {print s, NR}'

# _DISABLED environment variables in production code
git grep -ohP '\b[A-Z][A-Z0-9_]*_DISABLED\b' 92cde294f -- '*.go' ':!*_test.go' | sort -u

# files gofmt would change
git ls-files '*.go' | grep -vE '\.pb|pulsar' | xargs gofmt -l | wc -l
```

The six variables are `DAPI_API__MLNODE_METRICS_DISABLED`, `DAPI_API__MLNODE_PING_DISABLED`, `DAPI_CHAINORACLE_DISABLED`, `DEVSHARD_GATEWAY_DISABLED`, `DEVSHARD_GATEWAY_HOST_PING_DISABLED` and `DEVSHARD_GATEWAY_RPC_STATS_DISABLED`. The two `DAPI_API__MLNODE_*` names are documented in comments in `decentralized-api/apiconfig/config.go:78,82` and are read through the `koanf` configuration loader, not through `os.Getenv`.

### The policy

1. **New and changed code follows the guide.** A line you add or change meets the rules. Run lint on those lines: `golangci-lint run --new-from-rev=<base>` reports an issue only on a line the pull request changed, so touching an old file does not make you answer for the rest of it. The `dont_panic.yml` workflow is the exception: it lints all of `inference-chain`.
2. **A violation in a function or file that is already in your diff for its own reason MAY be fixed in passing, when the fix stays small.** Example: a pull request that changes `common/probe/parse.go` for a functional reason can also let `gofmt` realign the two comments at lines 14-15, a four-line change. If the fix touches lines that have nothing to do with the pull request, do not make it.
3. **A change whose only purpose is style goes in its own pull request, never inside one about something else.** That covers splitting a file over 500 lines (for example `devshard/cmd/devshardctl/redundancy.go`, 5407 lines), rewriting sleeping tests (for example the 18 sleeps in `devshard/cmd/devshardd/session/validation_retry_test.go`, which need an injected clock in the code under test first), running `gofmt` over a file with a long diff, and moving constants out of a package. Such a pull request changes no behaviour, and its description says so, so a reviewer can read it as a move and not as a change.
4. **A released environment variable is never renamed without a compatibility path.** Operators set `DEVSHARD_GATEWAY_HOST_PING_DISABLED`, and the test-environment generator writes it (`devshard/testenv/cmd/gencompose/compose.go:360`); renaming it to `DEVSHARD_GATEWAY_HOST_PING_ENABLED` without a path switches the ping loop back on for every host that had turned it off. A compatibility path means the code accepts both names for at least one release, the new name wins when both are set, the old name is logged as deprecated and documented as such, and the removal is announced in the release notes.
5. **A neighbour's violation is not a reason to add one.** A new `_DISABLED` variable, a new sleeping test or a new responsibility in a file over 500 lines is a new violation, whatever the neighbouring code does.

When you find a violation you are not allowed to fix under rules 2 and 3, report it in the pull request or open an issue, with the file and line.
