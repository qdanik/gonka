# mlnode

Everything dapi says to an ML node and everything it concludes about one lives here: probing, a per-node health verdict, actuation (stop, inference up, PoC start and stop, restart), the validation ledger, and the admission rule routing asks before it sends inference to a node. The broker states each node's intent with `Upsert`, reads health with `Status` and routing with `Admission`, and reports inference outcomes with `ReportOutcome`; the admin API fields `current_status`, `poc_current_status`, `ml_node_version`, `poc_validation_inference` and `event_stream` are derived from `Status`.

See [proposals/mlnode-link/README.md](../../proposals/mlnode-link/README.md) for the design.

## Owns

- The HTTP client (`client`) and an in-memory fake ML node for tests (`mlnodetest`).
- One verdict per node: Unknown, OK, Suspect, Failing, Restarting, Down. Counted errors restart vLLM once the latest serving probe has failed too, subject to a per-node backoff and a fleet cap; the thresholds are in [Constants and configuration](../../proposals/mlnode-link/README.md#constants-and-configuration).
- The planner and the actions that converge a node on its desired mode.
- The validation ledger: jobs dispatched to a node and not yet answered. While a node has outstanding jobs, `Admission` caps the inference it takes and ranks it `RankValidating`; the cap is gone on the call after the last verdict, once every outstanding job has expired, or when the node's desired mode leaves validation. Outstanding jobs also hold a restart (`HoldValidation`) and keep the planner from stopping PoC on the node until they are answered or expired. Each node's count is the gauge `mlnode_validation_outstanding{node_id}`, deleted with the node.
- `ValidationExecutors(model)`: the nodes whose desired mode is validation, that are healthy and whose stop of the stage's PoC is done. `DispatchValidation` stamps the request with the node's `NodeNum` and enters the job in the ledger before the request leaves, so a verdict that overtakes the response still finds it; a failed request takes the job out again. The validated callback hands its verdict to `RecordVerdict` before any phase check, so a callback the vote path drops still releases its job.

## Does not own

- Which node serves a request (least-busy, affinity): the broker. The link answers only whether a node may take one more request and how it ranks.
- PoC sampling, proof checks, vote submission and the validation retry policy.
- What each node should do: the broker computes the desired mode and calls `Upsert`.

## Files

| File | What |
|---|---|
| `link.go`, `dispatch.go` | `Link` interface and its `Service`; validation dispatch and verdicts |
| `node.go`, `publish.go`, `probe.go`, `actions.go` | one node: probe loops, verdict, plan, act, published status |
| `verdict.go`, `errorwindow.go`, `observation.go`, `traffic.go` | pure health state machine and its evidence |
| `admission.go`, `planner.go` | pure admission rule and planner |
| `restarts.go`, `validation.go` | clock-free trackers: restart backoff and cap, validation ledger |
| `events.go` | event fan-out that never blocks the link |
| `stream.go` | one node's event stream: reconnect, events as observations, resync |
| `config.go`, `spec.go`, `status.go` | constants and environment, input contract, published status |

`errorwindow.go`, `verdict.go` and the trackers take the time as an argument; no pure file starts a goroutine.

A control probe takes `poc_status` and `inference_healthy` from the state answer and a node that had a real request succeed within `ProbeInterval` while vLLM should serve skips its serving probe; the rules, including when `/pow/status` is read live, are in the [proposal](../../proposals/mlnode-link/README.md). A node whose state answer reports `event_stream` also gets an event stream (`GET /api/v1/events`, see [Event stream](../../proposals/mlnode-link/README.md#event-stream)): its events become observations, and control probes relax to 30 s while the stream delivers heartbeats. Every control probe also sets the node's `dapi_mlnode_ping_up` and `dapi_mlnode_ping_rtt_seconds` series, and removing a node deletes its series.

## Configuration

the `mlnode_link` keys `probe_interval`, `control_timeout`, `serving_timeout`, `validation_inference_share` and `event_stream_enabled` of the dapi config, or `DAPI_MLNODE_LINK__PROBE_INTERVAL`, `DAPI_MLNODE_LINK__CONTROL_TIMEOUT`, `DAPI_MLNODE_LINK__SERVING_TIMEOUT`, `DAPI_MLNODE_LINK__VALIDATION_INFERENCE_SHARE` and `DAPI_MLNODE_LINK__EVENT_STREAM_ENABLED` (default `true`) in the environment; defaults and validation rules are in [Constants and configuration](../../proposals/mlnode-link/README.md#constants-and-configuration). Every other threshold is a named constant in `config.go`.

## Tests

Pure files are tested with explicit times. Loops, hung requests and expiry run in `testing/synctest` bubbles against `mlnodetest`, so no test waits on real time.
