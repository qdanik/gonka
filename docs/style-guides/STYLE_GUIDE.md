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

Each section below is one file under `references/`. Find the rule you need in this list and open only its file; every file assumes "How the rules apply" above.

- [1. Protocol and wire compatibility](references/01-protocol-and-wire-compatibility.md)
  - 1.1 Signed bytes of an existing message are byte-identical
  - 1.2 A new field is signed and read by every verifier
  - 1.3 Encoding for signing is deterministic
  - 1.4 Only the chain branches on a protocol version
  - 1.5 A chain parameter has a defined value when it is absent
  - 1.6 A field is copied at every hop, in both directions
  - 1.7 Every path that accepts an artifact enforces the same rules
  - 1.8 An unknown version selects nothing
  - 1.9 A pre-check applies the rule the chain applies
- [2. Money and accounting](references/02-money-and-accounting.md)
  - 2.1 Conservation is checked with independent terms
  - 2.2 Arithmetic on money handles overflow, remainder and zero
  - 2.3 Every skip, throttle, pause and retry names who pays
  - 2.4 Bound load by pacing, never by dropping accounted work
  - 2.5 A guard on a request is verified on the response and applied before accounting
  - 2.6 A cost saving names the point after which the cost is committed
- [3. Limits and back-pressure](references/03-limits-and-back-pressure.md)
  - 3.1 A limit that replaces another is compared with the old ceiling per model
  - 3.2 A limit is checked as burst plus sustained at every layer it crosses
  - 3.3 A value from another party is bounded before it sizes anything
  - 3.4 Caller input only narrows what the operator allows
  - 3.5 A performance parameter comes with a measurement
  - 3.6 A threshold derived from a cadence is re-derived when the cadence changes
  - 3.7 A guard has a caller on the live path
- [4. Configuration](references/04-configuration.md)
  - 4.1 A boolean environment switch is named `_ENABLED`
  - 4.2 A released variable is renamed only through a compatibility path
  - 4.3 A default and a clamp are written once
  - 4.4 A new setting is documented where its neighbours are
  - 4.5 A setting names the situation that needs it
- [5. Concurrency and lifecycle](references/05-concurrency-and-lifecycle.md)
  - 5.1 A goroutine has an owner and a context
  - 5.2 State is written before the waiter is woken
  - 5.3 A lock covers every access and no outbound call
  - 5.4 State that must survive a restart is saved before it is acknowledged
  - 5.5 State needed by a later step is kept until that step has run
  - 5.6 A buffer scanned on every append scans only the new bytes
  - 5.7 A wait has a fixed bound and says what it waited for
- [6. Errors and logging](references/06-errors-and-logging.md)
  - 6.1 Errors are wrapped and classified by value, not by text
  - 6.2 An error is returned or logged, never dropped
  - 6.3 A failure to restore state at startup is surfaced
  - 6.4 A final failure is not retried
  - 6.5 A failing primary path still runs the fallback
  - 6.6 A log-once guard is keyed by every input that changes the output
- [7. Pagination and storage](references/07-pagination-and-storage.md)
  - 7.1 A next cursor is returned only when another item exists
  - 7.2 A page size is clamped on the server
  - 7.3 A page is cut in the store, not after loading everything
- [8. Layer boundaries](references/08-layer-boundaries.md)
  - 8.1 A protocol rule has one copy, in the shared protocol package
  - 8.2 The shared protocol package imports no runtime
  - 8.3 A change for one layer does not edit code another layer's binary runs
  - 8.4 A move into a shared package is checked per consumer, field by field
  - 8.5 A removal ships with an inventory of what it deletes
  - 8.6 A quantity has one unit, one name and one default across layers
  - 8.7 State changes through methods of the type that owns it
  - 8.8 A helper is moved to a common package, not copied around an import cycle
- [9. Naming and magic values](references/09-naming-and-magic-values.md)
  - 9.1 Names are full words and match the behaviour
  - 9.2 A number with a meaning is a named constant
  - 9.3 An empty string or a zero is not a sentinel
  - 9.4 Wire strings and enums live in one place, grouped
  - 9.5 A production file stays under 500 lines
- [10. Comments and docs](references/10-comments-and-docs.md)
  - 10.1 A comment states a contract or a local reason in one to three lines
  - 10.2 Comments stay out of blocks and off unexported names
  - 10.3 A comment, a doc and a description are claims verified against the code
  - 10.4 Markdown is one line per paragraph and carries no run numbers
- [11. Tests](references/11-tests.md)
  - 11.1 A test carries a Test flow block and reads as behaviour
  - 11.2 A test never waits in real time
  - 11.3 A test fails when the code is wrong
  - 11.4 A fake applies the rules of what it replaces
  - 11.5 A test asserts behaviour, not implementation
  - 11.6 A test is deterministic and fast
- [12. Commits and pull requests](references/12-commits-and-pull-requests.md)
  - 12.1 A change names the production trigger that needs it
  - 12.2 One commit per problem area
  - 12.3 A change is the smallest one that does the job
  - 12.4 Unrelated work goes in its own pull request
  - 12.5 A commit message is a subject and one or two sentences
- [Existing code](#existing-code), below in this file: how the rules apply to code that does not follow them yet, and commands that measure violations.
- [Reviewer checklist](references/reviewer-checklist.md): the checks a reviewer runs on a diff, one line per check, grouped by section.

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
