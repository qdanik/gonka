# 8. Layer boundaries

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

Each layer has one job: the shared protocol package defines the rules that hosts, verifiers and the chain judge, the gateway runs requests, the host daemon serves them and the chain module settles them. A rule has one home.

## 8.1 A protocol rule has one copy, in the shared protocol package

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

## 8.2 The shared protocol package imports no runtime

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

## 8.3 A change for one layer does not edit code another layer's binary runs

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

## 8.4 A move into a shared package is checked per consumer, field by field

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

## 8.5 A removal ships with an inventory of what it deletes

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

## 8.6 A quantity has one unit, one name and one default across layers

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

## 8.7 State changes through methods of the type that owns it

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

## 8.8 A helper is moved to a common package, not copied around an import cycle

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
