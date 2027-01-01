# 12. Commits and pull requests

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

A pull request is read by someone who must decide whether it is needed, whether it is right and whether it can be undone.

## 12.1 A change names the production trigger that needs it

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

## 12.2 One commit per problem area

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

## 12.3 A change is the smallest one that does the job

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

## 12.4 Unrelated work goes in its own pull request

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

## 12.5 A commit message is a subject and one or two sentences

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
