# mlnodeapi

HTTP client for one ML node. It owns requests, transports and failure phases; it decides nothing about node health.

- Control plane (`ControlURL`): `/api/v1/state`, `/readyz`, `/api/v1/stop`, `/api/v1/inference/up`, `/api/v1/inference/pow/*`.
- Serving plane (`ServingURL`): `/health`, `/v1/models`.
- `State` carries `poc_status` and `inference_healthy` when the image reports them; both are empty on older images.
- Probes (state, readiness, health, models, PoC status) and actions (stop, inference up, PoC init, generate and stop) use separate connection pools, see `Transports`.
- No call has a client-side timeout. The caller's context carries the deadline.
- Every error is a `PhaseError` naming the phase the exchange stalled in: `dns`, `connect`, `write`, `first_byte`, `status` or `body`. A non-2xx answer wraps a `StatusError`.
- The PoC request and response types are aliases of the `mlnodeclient` wire types. The state, inference-up and models bodies are copies that `TestWireFormatMatchesMlnodeclient` checks.

`mlnodetest` holds an in-memory fake ML node for tests.

See [proposals/mlnode-link/README.md](../../../proposals/mlnode-link/README.md).
