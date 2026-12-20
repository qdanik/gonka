# dapi to ML node link

Package `decentralized-api/mlnode` owns every exchange between dapi and its ML nodes: the HTTP client, probing, a per-node health verdict, actuation (stop, inference up, PoC start, stop, restart), the validation ledger, and the admission rule routing asks before it sends inference to a node. This document is the design the package follows. The package is added in steps; steps 1 and 2 (the client and the core) are not yet wired into the broker.

## Why

dapi learns about its ML nodes by polling. Every 60 s a status scan reads `/api/v1/state` on the control port and, for a node in INFERENCE, `/health` on the serving port. A single missed `/health` marks the node FAILED and takes it out of routing at once. The reconciler re-checks within 30 s and restarts vLLM if the re-check also fails. During PoC validation, nodes whose vLLM build reports `poc_validation_inference` already take inference, but dapi then ignores their health, bounds how much inference they take only by the static `MaxConcurrent`, and does not know when their validation work is done.

## Decisions

1. Inference stays available on a node during PoC validation, and validation has priority over inference. Nodes whose image lacks the capability fall back to the older behaviour, per node.
2. Automatic vLLM restart is on, with no switch.
3. A Suspect node keeps receiving traffic. A restart is triggered by three counted errors in less than 15 s when the latest serving probe has also failed, so request errors alone, such as cancels an older devshardd reports as transport errors, never restart a node whose `/health` answers. A quarter of the fleet at most restarts in parallel, and restarts of the same node back off.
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
| Restarting | OK | the restart succeeded and a serving probe succeeds; the error window is cleared and no restart is owed |
| Restarting | Failing | the restart failed, was superseded or timed out; a restart is owed, the backoff doubles and the node stays Failing until it ends, then restarts again under the fleet cap |
| any | Down | three consecutive control misses |
| Down | Unknown | two consecutive control successes; the next probe decides |

A restart is owed from a failed restart or restart timeout until a healthy serving probe answers while vLLM is expected and serving, or until the desired mode stops running vLLM. A control-plane outage in between does not clear it, so the backoff still applies when the node comes back.

A Suspect node keeps receiving traffic, ranked last. `HardwareStatus` keeps the chain vocabulary: OK and Suspect map to INFERENCE in inference mode and to POC in PoC modes, stopped maps to STOPPED, Failing, Restarting and Down map to FAILED, Unknown maps to UNKNOWN. A node whose last action failed and that is not yet what Desired asks for (`Status.ActionFailed`, for example an inference up that keeps failing) maps to FAILED whatever its health, as `broker` does for every failed command.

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
| PoC generate, stopped | any | any | not routable |

Validation stays first in two layers. Inside the ML node, vLLM's priority scheduling serves PoC requests ahead of inference where the image has it. In dapi, the cap `max(1, floor(configured * ValidationInferenceShare))` applies while the node has outstanding validation jobs; requests already running are not interrupted. A validating node ranks after an equally loaded non-validating node.

The cap is lifted by the ledger. A dispatched job enters the ledger only after the ML node accepted it. A verdict removes it, attributed by `node_id` when the callback carries a non-zero value (node numbers start at 1), otherwise to the only node holding an outstanding job with that key. An ambiguous key is ignored; the job leaves through expiry. Duplicate verdicts count once. `Admission` reads the outstanding count on every call, so the cap is gone on the next request after the last verdict. A lost callback holds the cap and any restart for at most the job expiry; a job older than that is not counted, and its drained event can come up to one probe interval later. The stage is cleared at the end-of-validation block.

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

The ML node keeps the last 64 events. A reconnect with `Last-Event-ID` of the same boot and a sequence still held gets the missed events and no `hello`; any other reconnect gets a `hello`. A subscriber that stops reading is dropped, and at most 16 streams are served at once (`503` beyond that).

The link treats the first event of a connection as proof that the stream is live, and reads the rest as evidence:

- A heartbeat is a successful control observation without a state. It also refreshes the age of the capability reading, because the ML node pushes a `state` event when the flag changes.
- A `hello` or `state` event is a successful control observation with its state; a `pow` event likewise. An IDLE status right after an active one is not taken from the push: a control probe reads it live, as for a probe answer. Events never end the wait for the state after an action; only a probe does.
- A `backend` event with `healthy: false` is one counted serving error when the node is expected to serve vLLM. Serving probes keep their cadence, so a dead vLLM is still confirmed by `/health`.
- A `hello` with another `boot_id` than the one seen before is a resync: an immediate control probe and an immediate serving probe.
- Silence for three heartbeat intervals (6 s), or a connection that ends, counts one control miss and asks for an immediate control probe. Three misses make a node Down, so the lost stream is the first miss of a node whose control plane is gone, and a node whose control plane answers is probed once and stays OK.
- A connection that delivers nothing within 5 s is dropped without a miss and the node stays on polling, as behind a proxy that buffers the stream.
- Reconnects wait the base 1 s doubled per consecutive failure up to 30 s, shortened by up to 50 % at random, and the wait is back to the base after a connection that delivered an event. The link resumes with the last id it saw.

While the stream is live and the node is OK with no action waiting for its state, control probes relax from `ProbeInterval` to 30 s. Serving probes and every other health are unchanged. The control loop takes the longer wait when it next schedules a probe, so the probe already scheduled still runs.

`deploy/join/nginx.conf` serves `/api/v1/events` and `/v3.0.8/api/v1/events` on port 8080 with `proxy_buffering off` and a 30 s read timeout; the `X-Accel-Buffering: no` header of the ML node asks the same of any other proxy.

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

## Migration steps

1. HTTP client: `mlnode/client` and `mlnode/mlnodetest`. Pure addition.
2. Core: verdict, error window, admission, planner, restarts, ledger, node loop, facade. Not wired into the broker.
3. Health and control switch: wire the broker, routing, inference outcomes and version handling to the link, and delete the old polling, reconciler and client.
4. Validation with concurrent inference: dispatch and verdicts through the link, the admission cap, executor selection, capability freshness.
5. Event stream: an ML node endpoint, `client.Events`, a stream reader in the link, an nginx location. Old images keep polling; dapi works with both.

There is no runtime switch back to the old code.

## Open questions

1. What share of `MaxConcurrent` should a capable node admit while it has outstanding validation jobs? It starts at 0.25 and should be tuned from metrics.
2. Should validation dispatch prefer idle executors over capable nodes that are serving?
3. Is five minutes right for the validation job expiry at the largest sample sizes and slowest models?
4. Does every deployed vLLM PoC plugin submit PoC requests at higher priority than inference and echo `node_id` in verdict callbacks?
