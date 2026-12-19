# Reviewer checklist

Part of the [gonka style guide](../STYLE_GUIDE.md); read its 'How the rules apply' first.

Run these on a diff, one line per check. A breach is a finding with the rule it breaks. A check that the diff does not reach is answered with the evidence that it is not reached, never skipped.

**[1. Protocol and wire compatibility](01-protocol-and-wire-compatibility.md#1-protocol-and-wire-compatibility)**

- Does the diff touch signed or hashed bytes, a message definition or a domain tag? If so, build the old bytes from one fixture at the base and at the head and compare them byte for byte (1.1).
- Is every field the diff adds inside the signed bytes, read by the chain, and set non-zero in the fixture (1.2)?
- Is any signed encoding built from map iteration or unsorted keys (1.3)?
- Does host or gateway code keep an arm for an older protocol major (1.4)?
- For each chain parameter read, what does an absent or zero value mean, and do all hosts of a group read it from the escrow (1.5)?
- Is every added field copied at every hop in both directions (1.6)?
- Do the live path and every replay or stored path emit the same bytes and enforce the same rules (1.7)?
- Is an unknown version resolved in one place (1.8), and does a pre-check use the chain's rule (1.9)?

**[2. Money and accounting](02-money-and-accounting.md#2-money-and-accounting)**

- Is each term of a conservation equation computed independently (2.1)?
- Does each sum, product and division on an amount check overflow, assign the remainder and define zero (2.2)?
- For each new skip, throttle, pause, retry or timeout branch: what happens to the nonce, who pays the fee, which host is charged, what does the user wait (2.3)?
- Does a load limit pace work and never drop accounted work (2.4)?
- Is a request guard applied before charging, verified on the response and applied once (2.5)?
- Does a claimed saving act before the cost is committed (2.6)?

**[3. Limits and back-pressure](03-limits-and-back-pressure.md#3-limits-and-back-pressure)**

- For a replaced limit, is there a per-model table of the old and new ceiling and a test that pins it (3.1)?
- For each limit, are burst and sustained stated per layer, and which layer refuses first (3.2)?
- Is each peer, environment or chain value bounded before it sizes anything or enters arithmetic (3.3)?
- Can caller input only narrow an operator limit (3.4)?
- Does each performance parameter come with a measurement (3.5), and was every threshold that depends on a cadence re-derived (3.6)?
- Does each new guard have a caller on the live path and a test that enters there (3.7)?

**[4. Configuration](04-configuration.md#4-configuration)**

- Does any variable end in `_DISABLED`, and was a rename done in the variable, the field and the JSON key together (4.1)?
- Was a released name renamed without a compatibility path (4.2)?
- Is each default and clamp written once (4.3)?
- Is each new setting documented next to its neighbours, and does every changed doc sentence match the code (4.4)?
- Does each new setting name the situation that needs it (4.5)?

**[5. Concurrency and lifecycle](05-concurrency-and-lifecycle.md#5-concurrency-and-lifecycle)**

- Does each goroutine have an owner and a context from its caller (5.1)?
- For each wake, is everything the waiter reads written before it (5.2)?
- Is shared state accessed under one lock that is not held across a call (5.3)?
- Is state persisted before it is acknowledged, and does an old store load in the new binary (5.4)?
- Is anything forgotten before the step that needs it (5.5)?
- Is any buffer rescanned on every append or any window slot overwritten early (5.6)?
- Does each wait have a named bound and a message (5.7)?

**[6. Errors and logging](06-errors-and-logging.md#6-errors-and-logging)**

- Are errors wrapped with `%w` and classified by value, not by text (6.1), and is none dropped (6.2)?
- Is a failure to restore state at startup surfaced (6.3), and is a final failure never retried (6.4)?
- Does the fallback still run when the primary path fails (6.5)?
- Is each log-once or memo key complete (6.6)?

**[7. Pagination and storage](07-pagination-and-storage.md#7-pagination-and-storage)**

- Is a next cursor returned only when another item exists (7.1)?
- Is the page size defaulted and clamped (7.2) and the page cut in the store (7.3)?

**[8. Layer boundaries](08-layer-boundaries.md#8-layer-boundaries)**

- Is each protocol rule defined once in the shared protocol package (8.1), and does that package import no runtime (8.2)?
- Does a change for one layer leave code another layer's binary runs untouched (8.3)?
- For a move into a shared package, is there a per-consumer, per-field table (8.4)?
- For a removal, is there an inventory with every row present, dropped by design or lost (8.5)?
- Does each quantity carry one unit, one name and one default (8.6), and does state change through its owner's methods (8.7)?
- Was a helper copied around an import cycle (8.8)?

**[9. Naming and magic values](09-naming-and-magic-values.md#9-naming-and-magic-values)**

- Do names match behaviour (9.1), and is each meaningful number a named constant (9.2)?
- Is any `""` or `0` used as a sentinel (9.3)?
- Are wire strings and enums in the vocabulary file and declarations grouped (9.4)?
- Does any production file pass 500 lines (9.5)?

**[10. Comments and docs](10-comments-and-docs.md#10-comments-and-docs)**

- Does each comment state a contract or a local reason, with no history (10.1)?
- Is any comment inside a const or var block or on an unexported name (10.2)?
- Is every comment, doc and description sentence true against the code (10.3)?
- Are Markdown paragraphs one line each, with no run numbers (10.4)?

**[11. Tests](11-tests.md#11-tests)**

- Does each test have a Test flow block and a behaviour name (11.1)?
- Is there any real sleep, timer, ticker or polling loop (11.2)?
- Would each test fail if the code were wrong, and does it enter through the production path (11.3)?
- Do the fakes apply the real rules (11.4)? Do tests assert behaviour (11.5)? Are they deterministic and fast (11.6)?

**[12. Commits and pull requests](12-commits-and-pull-requests.md#12-commits-and-pull-requests)**

- Does the description name a production trigger, its likelihood and what is seen without the change (12.1)?
- One commit per problem area (12.2), smallest change (12.3), unrelated work split out (12.4), message in the right shape (12.5)?
- Do `gofmt -l` on the changed files and `golangci-lint run --new-from-rev=<base> ./...` in each touched module print nothing?
