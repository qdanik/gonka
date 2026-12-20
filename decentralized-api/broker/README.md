# Broker Architectural Overview

The `broker` package keeps the intent for each distributed machine learning node and the node registry, and states that intent to the ML node link (`mlnodelink`), which converges the nodes and keeps their health. The intent follows the network's current phase (e.g., `Inference`, `PoC Generate`, `PoC Validate`).

The architecture is designed around the following key principles:

1.  **Hybrid Command and State-Driven Model**: The system uses a two-level approach.
    *   **Imperative Commands**: External actors, like the `OnNewBlockDispatcher`, issue explicit commands (e.g., `StartPocCommand`, `InitValidateCommand`) to the broker in response to specific blockchain events.
    *   **Declarative State Machine**: These commands are handled by the broker's command processor, which translates them into a declarative state by setting an **`IntendedStatus`** and **`PocIntendedStatus`** on the relevant nodes. The broker holds no belief about what a node is doing: the current status, PoC status, ML node version and validation capability are read from the link's status.
    *   **Validation**: `InitValidateCommand` states `PoC Validate` to every operational node except those preserved for inference, which keep serving unless this participant is under challenge. The PoC validator asks the link for the executors of a model and dispatches through it; the link stops PoC once per stage on each validating node, caps inference on a node that holds validation jobs and ranks it behind nodes that hold none.

2.  **Asynchronous Reconciliation Loop**: A central, continuously running goroutine, the `reconcilerLoop`, states the intent of every node to the link with `Upsert`. It runs periodically and can be triggered for immediate action via the `TriggerReconciliation()` method. A manual trigger is typically issued after a command has been processed to ensure the link sees the change in the nodes' intended state.

3.  **Thread-Safe State Management**: All access to the shared `nodes` map and their state is protected by a `sync.RWMutex`, ensuring that reads and writes from different goroutines are safe.

4.  **State Convergence Lives in the Link**: Calls to a node's API are made by the link, which cancels an outdated action when the intent changes and keeps the health verdict, restarts and admission of each node. See `decentralized-api/mlnodelink/README.md`.

5.  **Non-Blocking API**: All commands sent to the broker are fast, non-blocking operations. They update the `IntendedStatus` and trigger the reconciler, ensuring the command processor remains responsive.

---

### TODOs:

- [ ] ...

### UML Sequence Diagram

```mermaid
sequenceDiagram
    participant D as OnNewBlockDispatcher
    participant B as Broker (processCommands)
    participant R as Broker (reconcilerLoop)
    participant L as mlnodelink
    participant M as ML Node (External)

    D->>+B: Queues Command (e.g., StartPocCommand)
    B->>B: Updates IntendedStatus for all nodes
    B->>R: TriggerReconciliation()
    B-->>-D: Returns immediately

    loop Periodic Ticker / Manual Trigger
        R->>R: reconcile()
    end

    R->>L: Upsert(spec) for every node
    Note over R,L: The spec carries the desired mode, the model deployment and the PoC parameters.

    L->>+M: Probes and actions (state, stop, inference up, PoC start and stop)
    M-->>-L: Results
    L->>L: Updates the health verdict and the published status

    B->>L: Status, Admission and ReportOutcome
    Note right of B: Routing, the admin API and the chain diff read the link's status.
```
