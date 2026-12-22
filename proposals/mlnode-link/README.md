# dapi to ML node link

Package `decentralized-api/mlnode` owns every exchange between dapi and its ML nodes: the HTTP client, probing, a per-node health verdict, actuation (stop, inference up, PoC start, stop, restart), the validation ledger, and the admission rule routing asks before it sends inference to a node. This document is the design the package follows. Steps 1 to 5 of the migration are in place. The broker states each node's desired mode with `Upsert`, routes through `Admission` and reports inference outcomes with `ReportOutcome`, the validator picks executors with `ValidationExecutors` and sends jobs with `DispatchValidation`, and the validated callback hands verdicts to `RecordVerdict`. The old status scan, node workers and `mlnodeclient` package are deleted. Step 5 adds the ML node event stream as an extra signal source.

## Problem

Before this package, dapi learned about its ML nodes from one fleet-wide status scan. `nodeStatusQueryWorker` ran every 60 s, or on a trigger after a failed request, and for each node read `/api/v1/state` on the control port and, for a node in INFERENCE, `/health` on the serving port, each with a 5 s timeout. The result became the node's `CurrentStatus`, which routing reads and which is copied to the chain. A reconciler loop compared that status with the intended one every 30 s and ran stop, inference up and PoC commands on per-node workers. PoC validation dispatch lived in `poc/validator.go` and called the ML node through clients the broker built per call. Health, actuation and validation each held part of the picture, actions had no deadline of their own, and every timer was a real one.

The failures that matter, with the code before this package (`decentralized-api/broker`, `decentralized-api/mlnodeclient`, `decentralized-api/poc/validator.go`):

| Failure | Old behaviour | What this design does instead |
|---|---|---|
| False FAILED on one missed `/health` | `queryNodeStatus` sets FAILED when one `/health` gets no answer within 5 s, and the node leaves routing at once. `InferenceUpNodeCommand` re-checks once and, if that also fails, stops and redeploys vLLM, with no per-node backoff and no fleet-wide cap. | A failed probe makes the node Suspect, still routed and ranked last. A restart needs three counted errors within 15 s and a failed last serving probe, and is subject to a per-node backoff (1 min, doubling up to 15 min) and a cap of a quarter of the fleet. |
| Sick capable node ignored during validation | `nodeAvailable` skips the `CurrentStatus` check when `ServesInferenceDuringValidation` holds, so a capable node the scan marked FAILED stays routable until the validation phase ends. | `Admission` applies the health verdict in every mode; a Failing, Restarting or Down node is not routable during validation either. |
| Inference crowds out validation | The only bound on inference to a validating capable node is `LockCount >= MaxConcurrent` in `nodeAvailable`, the same as in the inference phase. | While the node has outstanding validation jobs, admission caps it at a 0.25 share of `MaxConcurrent` (at least 1) and ranks it after non-validating nodes; the cap is gone on the next routing call after its last verdict. |
| Slow detection of a dead node | A node without traffic is queried once per 60 s scan. A triggered scan is debounced by 2 s and skips any node whose status was set in the last 60 s (`StatusTimestamp`). | Each node has its own control and serving probe loops, every 5 s and every 2 s while Suspect, with a 2 s control timeout; three consecutive control misses make it Down and unroutable. |
| Hung actions with no deadline | `reconcile` runs each command under a context with no deadline, so every call is bounded only by the 15 min `Timeout` set in `mlnodeclient.NewNodeClient`. While the command runs, `ReconcileInfo` keeps the node out of routing. | Each action has its own deadline (stop 2 min, inference up 15 min, PoC commands 30 s, validation dispatch 20 s, dial 2 s), and a new desired state cancels the action in flight. |
| Flapping status produces chain transactions | `convertInferenceNodeToHardwareNode` copies `CurrentStatus` into the hardware node, and `syncNodes` submits a hardware diff every 60 s when `areHardwareNodesEqual` sees a changed status. Each INFERENCE and FAILED flip from the rows above becomes a transaction. | Suspect maps to INFERENCE (or POC in PoC modes); only Failing, Restarting and Down map to FAILED, so one missed probe or one failed request leaves the chain status unchanged. |
| Lost verdict callbacks | `dispatchToMLNode` treats a job as done once the ML node queues it, and the validated callback handler does not track which node answered. A callback that never arrives leaves no trace. | The ledger holds each job against its node until the verdict or a 5 min expiry and exports the count as `mlnode_validation_outstanding`. A lost verdict is still not re-dispatched; it holds the cap and a restart for at most the expiry. |
| Capability flag lost on one miss | `queryNodeStatus` resets `PoCValidationInference` to false when `/api/v1/state` fails, so one control miss takes a capable node out of validation-time routing until the next good scan. | The last value is kept with its read time; a failed read does not reset it, and it becomes unknown (fails closed) after 15 s. |
| Timeouts counted as node faults | devshardd's `ClassifyMLNodeHTTP` calls any failure with an ended caller context a timeout, `doWithLockedNode` reports timeouts as `TRANSPORT_ERROR`, and `ReleaseMLNode` answers with a fleet-wide status scan. A user who disconnects triggers a scan. | A timeout or cancellation is `OutcomeTimeout` and never counts toward the restart rule. devshardd reports it as `TIMEOUT`, and a transport error from an older devshardd cannot restart a node whose `/health` answers. |
| Real sleeps | `getNodesWithRetryConfig` waits 5 s between retries with `time.Sleep`, and the scan and reconciler run on real tickers. | The validator waits through an injected `after`; the package's tests run the probe loops in `synctest` bubbles, and its pure files take `now` as an argument. |

## Decisions

1. Inference stays available on a node during PoC validation, and validation has priority over inference. Nodes whose image lacks the capability fall back to the older behaviour, per node.
2. Automatic vLLM restart is on, with no switch.
3. A Suspect node keeps receiving traffic, unless its last serving probe got no answer at all (connection refused or reset, 502 or 503); a counted request error starts that probe at once. A restart is triggered by three counted errors in less than 15 s when the latest serving probe has also failed, so request errors alone, such as cancels an older devshardd reports as transport errors, never restart a node whose `/health` answers. A quarter of the fleet at most restarts in parallel, and restarts of the same node back off.
4. The ML node event stream is an extra signal source on images that serve it, switched by `DAPI_MLNODE_LINK__EVENT_STREAM_ENABLED`. Polling stays for older images and never stops.
5. There is no runtime fallback to the old code. A switch exists only where it gates new behaviour, and is named `..._ENABLED`.

## Architecture

Signals dapi already receives are edge triggers: real inference outcomes, PoC verdict callbacks and chain phase changes. A level-triggered per-node reconciler with a short probe cadence is the safety net. The validation ledger counts dispatched and answered validation jobs per node, built from verdict callbacks that every PoC v2 image already sends. It is the signal that tells dapi when a node's validation work is done, and so when to lift the inference cap.

A control probe reads `poc_status` and `inference_healthy` from `/api/v1/state`. The state answer's `poc_status` is not the `/api/v1/inference/pow/status` aggregate: the ML node serves it from a status cache refreshed about every 2 s, shows all-VALIDATING as VALIDATING where `/pow/status` shows MIXED, and shows a backend status it cannot read (stopped, empty or a failed read) as IDLE where `/pow/status` shows MIXED. Admission and the planner treat GENERATING, VALIDATING and MIXED alike, so only the IDLE difference changes a decision. The probe reads `/pow/status` live when the state answer has no `poc_status` (older images), right after an action, and when the state answer says IDLE after a status that was not IDLE; every other probe uses the state answer.

A node that is OK and had a real request succeed within `ProbeInterval` skips its serving probe while vLLM should serve, because the outcomes are the evidence. A serving probe still runs at least once per error window, because a request can succeed while `/health` fails. Every other health keeps probing, and probing resumes once the traffic stops.

Pure files hold no state and start no goroutines: `errorwindow.go` and `verdict.go` take `now time.Time` as an argument, `admission.go` and `planner.go` need no time. `restarts.go` and `validation.go` are mutex-guarded trackers that take the time as an argument and read no clock. `node.go` runs two probe loops per node, control and serving, so a hung `/health` never delays the control probe. Four entry points of a node, all under its mutex, are probe and traffic evidence, a refresh, a new spec and an action result; each updates the verdict, publishes the status and plans the next action. `client` is the HTTP client, `mlnodetest` an in-memory fake ML node.

## Node health verdict

Only evidence that the node's serving or control plane is broken counts toward the restart rule.

| Signal | Counts | Why |
|---|---|---|
| Serving probe `/health` fails: transport error, non-200, or no answer within `ServingTimeout` | yes | a tiny request that vLLM answers in milliseconds when healthy |
| Control probe: `/api/v1/state` reports `inference_healthy` false while vLLM should serve | yes | the ML node's own view of its vLLM backends, without waiting for the next `/health` probe |
| Real inference: transport error (refused, reset, EOF, dial failure) | yes | the serving plane did not answer at all |
| Real inference: HTTP 5xx | yes | nginx, the ML node proxy or vLLM failed the request; vLLM answers bad input with 4xx |
| Real inference: timeout or caller cancellation | no | duration depends on prompt, output length and, during validation, on PoC work running first |
| Real inference: HTTP 4xx | no | the request, not the node |
| State, from a probe or the event stream, reports STOPPED while vLLM was serving and no action of the link or spec change explains it | yes, at once | vLLM exited on its own; the node owes a restart, so its comeback goes through backoff and the fleet cap, not rule 5 |
| The first state read after a successful inference up reports STOPPED, whatever was observed before it; the read is from a probe, a stream event does not take its place | yes, at once | the inference up answered with vLLM running, so vLLM exited; the node owes a restart in any health, so a Down between the up and the read does not lose it |
| Control probe `/api/v1/state` fails | no | a restart is sent through the control plane; three consecutive misses make the node Down instead |
| PoC dispatch failure | no | validation retries already route around it |

`inference_healthy` false counts as a failed serving probe in the transitions below, not only as a counted error.

`errorwindow.go` keeps the times of counted errors in the last 15 s, the error window. Errors closer together than 1 s count once. Successes do not clear the window. The window is cleared when a restart completes and when a node leaves Down.

| From | To | When |
|---|---|---|
| Unknown | OK | first successful control probe, and a successful serving probe if the observed mode runs vLLM |
| Unknown | Suspect | the first serving probe fails |
| Unknown, OK or Suspect | Failing or Restarting | a restart is owed, the control plane is reachable and the desired mode runs vLLM: Restarting when no hold applies, else Failing under the hold |
| OK | Suspect | one counted error, or one control miss |
| Suspect | OK | no counted error in the error window, last control probe OK, and the last serving probe OK if vLLM should run |
| Suspect | Restarting | the third counted error inside the error window with a failed last serving probe, control plane reachable, desired mode runs vLLM, backoff elapsed, under the fleet cap, no outstanding validation |
| Suspect | Failing | the restart rule is met but one hold applies (backoff, fleet cap, validation, desired mode does not run vLLM) |
| Failing | Restarting | the hold ends, the control plane is reachable, the desired mode runs vLLM, and the node still has a counted error in the error window, a failed last serving probe, or no vLLM serving |
| Failing | OK | the node healed: no counted error in the error window, no failed last serving probe, and vLLM serving whenever the desired mode runs it; the pending restart is dropped. While a restart is owed, a healthy serving probe is required as well |
| Restarting | OK | the restart succeeded and a serving probe succeeds while the ML node does not report STOPPED (an answer that meets a STOPPED state is discarded); the error window is cleared and no restart is owed |
| Restarting | Failing | the restart failed, was superseded or timed out; a restart is owed, the backoff doubles (a restart the ML node answered with 502 or 503 or refused, as it does while it boots or restarts its own app, does not count: a stop met this way is retried every 5 s up to 12 times and then backs off, and a later call met this way is retried at once the first time and then backs off) and the node stays Failing until it ends, then restarts again under the fleet cap |
| any | Down | three consecutive control misses |
| Down | Unknown | two consecutive control successes; the next probe decides |

A restart is owed from a vLLM exit (the STOPPED rows of the evidence table), a failed restart or a restart timeout until a healthy serving probe answers while vLLM is expected and serving, or until the desired mode stops running vLLM. A control-plane outage in between does not clear it, so the backoff still applies when the node comes back.

A Suspect node keeps receiving traffic, ranked last, unless its last serving probe got no answer at all (`Status.ServingUnanswered`); it is routable again after a serving probe succeeds. `HardwareStatus` keeps the chain vocabulary: OK and Suspect map to INFERENCE in inference mode and to POC in PoC modes, stopped maps to STOPPED, Failing, Restarting and Down map to FAILED, Unknown maps to UNKNOWN. A node whose last action failed and that is not yet what Desired asks for (`Status.ActionFailed`, for example an inference up that keeps failing) maps to FAILED whatever its health, as `broker` does for every failed command.

## Planner

`planAction(desired, status, progress)` is pure; progress is what the link remembers of its own work on the node: the deployed fingerprint, the PoC stages started and stopped, and a pending restart. Rules, in order:

1. Down or Unknown: no action. A restart of an unobserved node is never safe, and this prevents restarts after a dapi restart.
2. An action is in flight: no action. A new desired state cancels the old action through its context, except a restart when the new desired mode runs vLLM and the deployment is the same.
3. Health Restarting is entered: restart (stop, then inference up with the desired deployment).
4. Desired inference, observed inference, loaded model and deployment fingerprint match: keep inference (stop a running PoC only) or no action.
5. Desired inference, observed not inference: inference up.
6. Desired PoC generate: during a wind-down, PoC stop while PoC work runs; else PoC start unless the node already generates the same stage, where a PoC of unknown stage counts as the same stage.
7. Desired PoC validate: stop PoC generation once per stage, then no action. If vLLM is not running, inference up with the desired deployment, because validation runs inside vLLM.
8. Desired stopped: stop unless observed stopped.
9. Failing or Restarting: no inference up from rule 5 or 7; only the restart brings vLLM back, so that backoff and the fleet cap apply.

## Deployment readiness

An inference up that replaces a running vLLM first checks that the ML node has the deployment's model: with vLLM still answering, a model that is not downloaded is started downloading and the redeploy is deferred, the running deployment keeps serving, the node reports no failure, and the redeploy is tried again after the action retry delay. An ML node without the model endpoints answers 404 or 405 and does not defer. A restart never defers, because vLLM is not serving.

The deployment fingerprint covers the model, its commit and the arguments. `Spec.AppliedFingerprint` seeds the progress of a node the link has not acted on, so a changed commit or argument list redeploys after a dapi restart although the loaded model is the same; `Status.DeployedFingerprint` publishes the fingerprint the link last applied, and the broker persists it.

## Validation with concurrent inference

A non-preserved node in the validation phase has desired mode PoC validate; vLLM stays up and generation is stopped once per stage. `Admission` answers per node:

| Desired mode | Capability | Health | Admission |
|---|---|---|---|
| inference | any | OK | routable, configured limit, normal rank |
| inference | any | Suspect | routable, configured limit, suspect rank |
| PoC validate | yes (fresh) | OK, outstanding 0 | routable, configured limit, normal rank |
| PoC validate | yes (fresh) | OK, outstanding > 0 | routable, the validation cap, validating rank |
| PoC validate | yes (fresh) | Suspect | routable, cap if outstanding > 0, suspect rank |
| PoC validate | no or unknown | any | not routable |
| any | any | Unknown, Failing, Restarting, Down | not routable |
| any | any | Suspect, last serving probe got no answer | not routable |
| PoC generate, stopped | any | any | not routable |

Validation stays first in two layers. Inside the ML node, vLLM's priority scheduling serves PoC requests ahead of inference where the image has it. In dapi, the cap `max(1, floor(configured * ValidationInferenceShare))` applies while the node has outstanding validation jobs; requests already running are not interrupted. A validating node ranks after an equally loaded non-validating node.

The cap is lifted by the ledger. A dispatched job enters the ledger before the request leaves, so a verdict that overtakes the response still finds it; a failed request takes it out again. A verdict removes it, attributed by `node_id` when the callback carries a non-zero value (node numbers start at 1), otherwise to the only node holding an outstanding job with that key. An ambiguous key is ignored; the job leaves through expiry. Duplicate verdicts count once. `Admission` reads the outstanding count on every call, so the cap is gone on the next request after the last verdict. A lost callback holds the cap and any restart for at most the job expiry; a job older than that is not counted, and its drained event can come up to one probe interval later. A node's jobs leave the ledger when its desired mode leaves PoC validate, when its endpoint changes, when the node is removed, or when they expire.

A node with outstanding validation jobs that meets the restart rule goes to Failing with a validation hold: it leaves inference routing at once, and the restart waits until the jobs are answered or expire, because a restart discards queued jobs.

Capability freshness: the last `poc_validation_inference` value read from `/api/v1/state` is kept with its time. A failed read does not reset it; the value becomes unknown when older than the capability max age, which fails closed.

## Event stream

The ML node serves `GET /api/v1/events` on its control port as `text/event-stream` and advertises it with `event_stream: 1` in `GET /api/v1/state`; images without it omit the field and keep being polled. The link opens the stream only when `DAPI_MLNODE_LINK__EVENT_STREAM_ENABLED` is on and the last state answer advertised it.

Every event has the id `<boot_id>:<seq>`, where `boot_id` changes with each start of the ML node process. The events:

| Event | Payload | Sent |
|---|---|---|
| `hello` | `{"boot_id", "state"}`, the `/state` snapshot | first on a connection that cannot be replayed (no `Last-Event-ID`, another boot, an id the ring no longer holds) |
| `heartbeat` | `{}` | after every 2 s without another event; carries the current sequence number |
| `state` | the `/state` snapshot | the manager state, loaded model, capability flag or backend health in `/state` changed |
| `pow` | the `/state` snapshot | only the PoC status changed |
| `backend` | `{"port", "healthy"}` | the ML node's own health loop flipped a vLLM backend |

The ML node keeps the last 64 events. A reconnect with `Last-Event-ID` of the same boot and a sequence still held gets the missed events and no `hello`; any other reconnect gets a `hello`. A subscriber that stops reading is dropped, and at most 16 streams are served at once (`503` beyond that). On `SIGTERM` or `SIGINT` the ML node ends every open stream, so the streams do not hold up its shutdown.

The link treats the first event of a connection as proof that the stream is live, and reads the rest as evidence:

- A heartbeat is a successful control observation without a state. It also refreshes the age of the capability reading, because the ML node pushes a `state` event when the flag changes.
- A `hello` or `state` event is a successful control observation with its state; a `pow` event likewise. An IDLE status right after an active one is not taken from the push: a control probe reads it live, as for a probe answer. Events never end the wait for the state after an action; only a probe does.
- A `backend` event with `healthy: false` is one counted serving error when the node is expected to serve vLLM. Serving probes keep their cadence, so a dead vLLM is still confirmed by `/health`.
- A `hello` with another `boot_id` than the one seen before is a resync: an immediate control probe and an immediate serving probe.
- Silence for three heartbeat intervals (6 s), or a connection that ends, counts one control miss and asks for an immediate control probe. Three misses make a node Down, so the lost stream is the first miss of a node whose control plane is gone, and a node whose control plane answers is probed once and stays OK.
- A connection that delivers nothing within 5 s is dropped without a miss and the node stays on polling, as behind a proxy that buffers the stream.
- Reconnects wait the base 1 s doubled per consecutive failure up to 30 s, shortened by up to 50 % at random, and the wait is back to the base after a connection that delivered an event. The link resumes with the last id it saw.

While the stream is live and the node is OK with no action waiting for its state, control probes relax from `ProbeInterval` to 30 s. Serving probes and every other health are unchanged. The control loop takes the longer wait when it next schedules a probe, so the probe already scheduled still runs.

`deploy/join/nginx.conf` serves `/api/v1/events` and `/v3.0.8/api/v1/events` on port 8080 with `proxy_buffering off` and a 30 s read timeout; the `X-Accel-Buffering: no` header of the ML node asks the same of any nginx in front of it, and other proxies are caught by the 5 s hello timeout.

## Constants and configuration

| Name | Value | Why |
|---|---|---|
| `ProbeInterval` | 5 s | under one request per second per node |
| `suspectProbeInterval` | 2 s | confirm or clear an error quickly |
| `ControlTimeout` | 2 s | the control plane answers in milliseconds |
| `ServingTimeout` | 5 s | vLLM `/health` under load |
| `DialTimeout` | 2 s | the default transport waits up to 30 s |
| `ProbeIdleConnTimeout` | 30 s | below nginx's default 75 s keep-alive |
| `errorWindowSpan`, `errorsToRestart`, `errorCoalesce` | 15 s, 3, 1 s | decision 3 |
| `controlMissesToDown`, `successesToLeaveDown` | 3, 2 | one lucky answer from a flapping node does not route traffic to it |
| `restartBackoffBase`, `restartBackoffMax`, `restartBackoffReset` | 1 min, 15 min, 30 min | doubling per consecutive restart of the same node, reset after 30 min of OK health |
| `restartStopRetryDelay`, `restartStopRetries` | 5 s, 12 | a restart whose stop finds the ML node unavailable does not count and is retried this far apart, this often, before it backs off |
| `restartCapFraction` | 0.25 (at least 1) | a fleet-wide cause is not fixed by restarting the fleet |
| `actionRetryDelay` | 30 s | wait before retrying a failed action; probes and verdict changes re-plan every node at once, so there is no separate resync timer |
| `restartConfirmTimeout` | 1 min | a finished restart that sees no healthy serving probe in this time falls to Failing under backoff |
| `stopTimeout`, `inferenceUpTimeout`, `pocCommandTimeout` | 2 min, 15 min, 30 s | bounds on actions |
| `validationDispatchTimeout` | 20 s | bound on queueing one validation job |
| `ValidationInferenceShare` | 0.25 (configurable) | share of `MaxConcurrent` admitted while validation is outstanding |
| `validationJobExpiry` | 5 min | a job with no verdict after this no longer holds the cap or a restart |
| `capabilityMaxAge` | 15 s | three probe intervals |
| `streamControlProbeInterval` | 30 s | control probes while a live stream delivers heartbeats |
| `streamHelloTimeout` | 5 s | the first event of a connection, or the stream is dropped and polling continues |
| `streamHeartbeatInterval`, `streamHeartbeatMisses` | 2 s, 3 | silence for 6 s is one control miss |
| `streamReconnectBase`, `streamReconnectMax`, `streamReconnectJitter` | 1 s, 30 s, 0.5 | doubling per failed connection, shortened by up to the jitter fraction |

Keys of the `mlnode_link` section of the dapi config (`apiconfig`), also read from the environment, validated so that the control timeout is at most half the probe interval and three failed serving probes, spaced one serving timeout plus the suspect probe interval apart, span less than the error window (with the defaults a serving timeout of 5.5 s or more is rejected): `DAPI_MLNODE_LINK__PROBE_INTERVAL`, `DAPI_MLNODE_LINK__CONTROL_TIMEOUT`, `DAPI_MLNODE_LINK__SERVING_TIMEOUT`, `DAPI_MLNODE_LINK__VALIDATION_INFERENCE_SHARE`. `DAPI_MLNODE_LINK__EVENT_STREAM_ENABLED` (default `true`, `false` turns the stream off) gates only the stream; polling is unaffected.

## Alternatives considered

Two choices were made separately: how node state reaches dapi, and how validation is kept ahead of inference on a node that serves both. Each architecture option replaces the old code with one package.

Polling with a per-node state machine. Each node is probed on a short cadence and a pure state machine applies the error rule; real traffic does not feed in, and no ML node change is needed. Not chosen because it has no signal for "this node's validation work is done", so an inference cap during validation would have to be held for the whole phase, and it ignores the request outcomes dapi already sees.

The ML node pushes events to dapi through a webhook. It needs a push client, a callback URL and inbound authentication on the ML node. Not chosen because older images push nothing, so polling has to be built anyway, and a dead node cannot push, so detection still rests on a heartbeat timeout.

A long-lived stream from the ML node with heartbeats, alone or with a level-triggered reconciler behind it. A connection reset reveals a dead node at once and state changes arrive as events. It needs a new ML node endpoint and an nginx change, and older images have no stream. Not chosen as the base because it helps only new images, and validation completion would be visible only if the vLLM PoC plugin exposed a queue depth, which it does not. It was added as step 5, an extra signal source on top of the chosen design.

For validation priority, a bounded wait queue in dapi would hold requests over the cap for a short time instead of refusing them. Not chosen because it adds latency and waiting logic to the broker's lock path and holds requests another node or miner could serve at once.

Ranking validating nodes last without a cap never refuses a request. Not chosen because under load every node fills to `MaxConcurrent` anyway, so it bounds nothing exactly when validation needs protection.

Relying only on vLLM's priority scheduling orders work inside the engine, but dapi still admits up to `MaxConcurrent` inference requests, whose KV cache use and preemptions slow validation. Older images and nodes where the operator overrides `--scheduling-policy` have no engine priority at all. It stays as the inner layer where the image has it.


## Why this design

The chosen design combines signals dapi already receives (inference outcomes, verdict callbacks, chain phase changes) with a per-node level-triggered reconciler, and caps inference on a node only while it has outstanding validation jobs. The decisive reason is the validation ledger: it is built from verdict callbacks that every PoC v2 image already sends, so of all the options only this one tells dapi when a node's validation work is done on the images deployed today. Its effects, compared with the old code and with the alternatives:

- A dead ML node is probed every 5 s and every 2 s once Suspect, and leaves routing after three consecutive control misses, instead of waiting for a 60 s scan ([Constants and configuration](#constants-and-configuration)).
- A restart needs three counted errors within 15 s with a failed last serving probe, under backoff, the fleet cap and the validation hold, where one missed `/health` followed by one failed re-check used to be enough; timeouts, cancellations, 4xx answers and control misses never count ([Node health verdict](#node-health-verdict)).
- A capable node keeps serving during validation with health applied, and its inference is bounded by the validation cap only while it has outstanding jobs; a lost callback holds the cap for at most 5 min ([Validation with concurrent inference](#validation-with-concurrent-inference)).
- Every probe and action has its own deadline, so a silent ML node holds a stop for at most 2 min and a PoC command for at most 30 s instead of up to 15 min ([Constants and configuration](#constants-and-configuration)).
- The chain sees FAILED only for Failing, Restarting and Down, so transient errors no longer produce hardware diffs.
- All dapi to ML node traffic goes through one package with pure files for the verdict, error window, admission and planner, injected time, and behaviour tests on fake time, replacing logic spread across the broker, its node workers, the validator and the old client.
- Nothing in steps 1 to 4 needs a new ML node image, and there is no switch back to the old code; the only configuration tunes thresholds.

## Migration steps

1. HTTP client: `mlnode/client` and `mlnode/mlnodetest`. Pure addition.
2. Core: verdict, error window, admission, planner, restarts, ledger, node loop, facade. Wired by step 3.
3. Health and control switch: wire the broker, routing, inference outcomes and version handling to the link, and delete the old polling, reconciler and client.
4. Validation with concurrent inference: dispatch and verdicts through the link, the admission cap, executor selection, capability freshness.
5. Event stream: an ML node endpoint, `client.Events`, a stream reader in the link, an nginx location. Old images keep polling; dapi works with both.

There is no runtime switch back to the old code.

## Open questions

1. What share of `MaxConcurrent` should a capable node admit while it has outstanding validation jobs? It starts at 0.25 and should be tuned from metrics.
2. Should validation dispatch prefer idle executors over capable nodes that are serving?
3. Is five minutes right for the validation job expiry at the largest sample sizes and slowest models?
4. Does every deployed vLLM PoC plugin submit PoC requests at higher priority than inference and echo `node_id` in verdict callbacks?
