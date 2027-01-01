# 10. Comments and docs

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

A comment and a doc are claims about the code. They are read more often than they are updated, so each one must be short, true and in the right place.

## 10.1 A comment states a contract or a local reason in one to three lines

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

## 10.2 Comments stay out of blocks and off unexported names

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

## 10.3 A comment, a doc and a description are claims verified against the code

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

## 10.4 Markdown is one line per paragraph and carries no run numbers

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
