# dapi to ML node link

Package `decentralized-api/mlnodelink` owns every exchange between dapi and its ML nodes: the HTTP client, probing, a per-node health verdict, actuation (stop, inference up, PoC start, stop, restart), the validation ledger, and the admission rule routing asks before it sends inference to a node. This document is the design the package follows. The package is added in steps; steps 1 and 2 (the client and the core) are not yet wired into the broker.

## Why

dapi learns about its ML nodes by polling. Every 60 s a status scan reads `/api/v1/state` on the control port and, for a node in INFERENCE, `/health` on the serving port. A single missed `/health` marks the node FAILED and takes it out of routing at once. The reconciler re-checks within 30 s and restarts vLLM if the re-check also fails. During PoC validation, nodes whose vLLM build reports `poc_validation_inference` already take inference, but dapi then ignores their health, bounds how much inference they take only by the static `MaxConcurrent`, and does not know when their validation work is done.

## Decisions

1. Inference stays available on a node during PoC validation, and validation has priority over inference. Nodes whose image lacks the capability fall back to the older behaviour, per node.
2. Automatic vLLM restart is on, with no switch.
3. A Suspect node keeps receiving traffic. A restart is triggered by three counted errors in less than 15 s. A quarter of the fleet at most restarts in parallel, and restarts of the same node back off.
4. An ML node event stream is a later step, an extra signal source on images that support it. Polling stays for older images.
5. There is no runtime fallback to the old code. A switch exists only where it gates new behaviour, and is named `..._ENABLED`.

## Architecture

Signals dapi already receives are edge triggers: real inference outcomes, PoC verdict callbacks and chain phase changes. A level-triggered per-node reconciler with a short probe cadence is the safety net. The validation ledger counts dispatched and answered validation jobs per node, built from verdict callbacks that every PoC v2 image already sends. It is the signal that tells dapi when a node's validation work is done, and so when to lift the inference cap.

Pure files take `now time.Time` as an argument and start no goroutines: `errorwindow.go`, `verdict.go`, `admission.go`, `planner.go`, `restarts.go`, `validation.go`. The loop in `node.go` runs one round per probe tick; `round(ctx, now)` can be driven synchronously. `mlnodeapi` is the HTTP client, `mlnodetest` an in-memory fake ML node.

## Node health verdict

Only evidence that the node's serving or control plane is broken counts toward the restart rule.

| Signal | Counts | Why |
|---|---|---|
| Serving probe `/health` fails: transport error, non-200, or no answer within `ServingTimeout` | yes | a tiny request that vLLM answers in milliseconds when healthy |
| Real inference: transport error (refused, reset, EOF, dial failure) | yes | the serving plane did not answer at all |
| Real inference: HTTP 5xx | yes | nginx, the ML node proxy or vLLM failed the request; vLLM answers bad input with 4xx |
| Real inference: timeout or caller cancellation | no | duration depends on prompt, output length and, during validation, on PoC work running first |
| Real inference: HTTP 4xx | no | the request, not the node |
| Control probe `/api/v1/state` fails | no | a restart is sent through the control plane; three consecutive misses make the node Down instead |
| PoC dispatch failure | no | validation retries already route around it |

`errorwindow.go` keeps the times of counted errors in the last `ErrorWindow` (15 s). Errors closer together than `ErrorCoalesce` (1 s) count once. Successes do not clear the window. The window is cleared when a restart completes.

| From | To | When |
|---|---|---|
| Unknown | OK | first successful control probe (and serving probe, if the observed mode runs vLLM) |
| OK | Suspect | one counted error, or one control miss |
| Suspect | OK | no counted error in the last `ErrorWindow`, last control probe OK, and the last serving probe OK if vLLM should run |
| Suspect | Restarting | the third counted error inside `ErrorWindow`, control plane reachable, desired mode runs vLLM, backoff elapsed, under the fleet cap, no outstanding validation |
| Suspect | Failing | the restart rule is met but one hold applies (backoff, fleet cap, validation, desired mode does not run vLLM) |
| Failing | Restarting | the hold ends and the node still has a counted error inside `ErrorWindow` or its last serving probe failed |
| Failing | OK | the node healed: no counted error in `ErrorWindow` and the last serving probe OK; the pending restart is dropped |
| Restarting | OK | the restart succeeded and a serving probe succeeds; the error window is cleared |
| Restarting | Failing | the restart failed or timed out; backoff doubles |
| any | Down | `ControlMissesToDown` consecutive control misses |
| Down | Unknown | `SuccessesToLeaveDown` consecutive control successes; the next probe decides |

A Suspect node keeps receiving traffic, ranked last. `HardwareStatus` keeps the chain vocabulary: OK and Suspect map to INFERENCE in inference mode and to POC in PoC modes, stopped maps to STOPPED, Failing, Restarting and Down map to FAILED, Unknown maps to UNKNOWN.

## Planner

`Plan(desired, status, hold, now)` is pure. Rules, in order:

1. Down or Unknown: no action. A restart of an unobserved node is never safe, and this prevents restarts after a dapi restart.
2. An action is in flight for the current generation: no action. A new generation cancels the old action through its context.
3. Health Restarting is entered: restart (stop, then inference up with the desired deployment).
4. Desired inference, observed inference, model matches: keep inference (stop a running PoC only) or no action.
5. Desired inference, observed not inference: inference up.
6. Desired PoC generate: PoC start unless the node already generates the same stage.
7. Desired PoC validate: stop PoC generation once per stage, then no action. If vLLM is not running, inference up with the desired deployment, because validation runs inside vLLM.
8. Desired stopped: stop unless observed stopped.

## Validation with concurrent inference

A non-preserved node in the validation phase has desired mode PoC validate; vLLM stays up and generation is stopped once per stage. `Admission` answers per node:

| Desired mode | Capability | Health | Admission |
|---|---|---|---|
| inference | any | OK | routable, configured limit, normal rank |
| inference | any | Suspect | routable, configured limit, suspect rank |
| PoC validate | yes (fresh) | OK, outstanding 0 | routable, configured limit, normal rank |
| PoC validate | yes (fresh) | OK, outstanding > 0 | routable, `ValidationInferenceCap(configured)`, validating rank |
| PoC validate | yes (fresh) | Suspect | routable, cap if outstanding > 0, suspect rank |
| PoC validate | no or unknown | any | not routable |
| any | any | Unknown, Failing, Restarting, Down | not routable |
| PoC generate, stopped | any | any | not routable |

Validation stays first in two layers. Inside the ML node, vLLM's priority scheduling serves PoC requests ahead of inference where the image has it. In dapi, the cap `max(1, floor(configured * ValidationInferenceShare))` applies while the node has outstanding validation jobs; requests already running are not interrupted. A validating node ranks after an equally loaded non-validating node.

The cap is lifted by the ledger. A dispatched job enters the ledger only after the ML node accepted it. A verdict removes it, attributed by `node_id` when the callback carries a non-zero value (node numbers start at 1), otherwise to the only node holding an outstanding job with that key. An ambiguous key records the answer and releases nobody; the job leaves through expiry. Duplicate verdicts count once. `Admission` reads the outstanding count on every call, so the cap is gone on the next request after the last verdict. A lost callback holds the cap and any restart for at most `ValidationJobExpiry`; the stage is cleared at the end-of-validation block.

A node with outstanding validation jobs that meets the restart rule goes to Failing with a validation hold: it leaves inference routing at once, and the restart waits until the jobs are answered or expire, because a restart discards queued jobs.

Capability freshness: the last `poc_validation_inference` value read from `/api/v1/state` is kept with its time. A failed read does not reset it; the value becomes unknown when older than `CapabilityMaxAge`, which fails closed.

## Constants and configuration

| Constant | Value | Why |
|---|---|---|
| `ProbeInterval` | 5 s | under one request per second per node |
| `SuspectProbeInterval` | 2 s | confirm or clear an error quickly |
| `ControlTimeout` | 2 s | the control plane answers in milliseconds |
| `ServingTimeout` | 5 s | vLLM `/health` under load |
| `DialTimeout` | 2 s | the default transport waits up to 30 s |
| `ProbeIdleConnTimeout` | 30 s | below nginx's default 75 s keep-alive |
| `ErrorWindow`, `ErrorsToRestart`, `ErrorCoalesce` | 15 s, 3, 1 s | decision 3 |
| `ControlMissesToDown`, `SuccessesToLeaveDown` | 3, 2 | one lucky answer from a flapping node does not route traffic to it |
| `RestartBackoffBase`, `RestartBackoffMax`, `RestartBackoffReset` | 1 min, 15 min, 30 min | doubling per consecutive restart of the same node, reset after 30 min OK |
| `RestartCapFraction` | 0.25 (at least 1) | a fleet-wide cause is not fixed by restarting the fleet |
| `ResyncInterval` | 30 s | level-triggered safety net |
| `StopTimeout`, `InferenceUpTimeout`, `PoCCommandTimeout` | 2 min, 15 min, 30 s | bounds on actions |
| `ValidationDispatchTimeout` | 20 s | bound on queueing one validation job |
| `ValidationInferenceShare` | 0.25 | share of `MaxConcurrent` admitted while validation is outstanding |
| `ValidationJobExpiry` | 5 min | a job with no verdict after this no longer holds the cap or a restart |
| `CapabilityMaxAge` | 15 s | three probe intervals |
| `SubscriberBuffer` | 64 | events per subscriber before coalescing |

Environment variables, validated so that every timeout is at most half its interval: `MLNODE_LINK_PROBE_INTERVAL`, `MLNODE_LINK_CONTROL_TIMEOUT`, `MLNODE_LINK_SERVING_TIMEOUT`, `MLNODE_LINK_VALIDATION_INFERENCE_SHARE`.

## Migration steps

1. HTTP client: `mlnodelink/mlnodeapi` and `mlnodelink/mlnodetest`. Pure addition.
2. Core: verdict, error window, admission, planner, restarts, ledger, node loop, facade. Not wired into the broker.
3. Health and control switch: wire the broker, routing, inference outcomes and version handling to the link, and delete the old polling, reconciler and client.
4. Validation with concurrent inference: dispatch and verdicts through the link, the admission cap, executor selection, capability freshness.
5. Event stream: an ML node endpoint, `mlnodeapi.Events`, a stream reader. Old images keep polling.

There is no runtime switch back to the old code.

## Open questions

1. What share of `MaxConcurrent` should a capable node admit while it has outstanding validation jobs? It starts at 0.25 and should be tuned from metrics.
2. Should validation dispatch prefer idle executors over capable nodes that are serving?
3. Is five minutes right for `ValidationJobExpiry` at the largest sample sizes and slowest models?
4. Does every deployed vLLM PoC plugin submit PoC requests at higher priority than inference and echo `node_id` in verdict callbacks?
