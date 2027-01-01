# 9. Naming and magic values

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

A reader should not need the author to know what a name or a number means.

## 9.1 Names are full words and match the behaviour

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

## 9.2 A number with a meaning is a named constant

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

## 9.3 An empty string or a zero is not a sentinel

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

## 9.4 Wire strings and enums live in one place, grouped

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

## 9.5 A production file stays under 500 lines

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
