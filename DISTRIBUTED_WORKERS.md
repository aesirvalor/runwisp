# Distributed workers

**Status:** Accepted architecture direction  
**Scope:** First-party remote execution managed by one RunWisp controller. This is not HA clustering.

## Product decision

RunWisp will support a central controller that owns task definitions, schedules, run history, worker assignments, and monitoring. Separate lightweight `runwisp-worker` processes connect outbound to that controller over WebSocket and execute dispatched work on their own hosts.

This deliberately expands the original single-daemon product vision. The ordinary local-only mode remains a first-class mode and must keep working unchanged when no workers are configured or reachable.

## Fixed behavior

- A task is either local or explicitly assigned to one remote worker. Remote execution is opt-in.
- A remote task has one permanent, operator-selected worker assignment. No automatic load balancing, reassignment, failover, or fallback to local execution.
- The controller owns cron schedules. Workers never schedule tasks.
- If the assigned worker is offline when a scheduled firing occurs, persist a failed run immediately with a clear `worker_unavailable` reason. Do not queue it for reconnect or replay it later.
- Run Now is unavailable in the UI when the assigned worker is offline, and the API must enforce the same rule.
- A worker process restart must leave its previously active executions failed/interrupted, with no automatic rerun. A manual Run Now after the worker returns online creates a new execution ID and preserves the old run record.
- A transient WebSocket disconnect alone does not prove that a child process stopped. Do not mark an active execution interrupted solely because the socket closed; reconcile using worker boot identity and durable execution state.
- Workers enforce their own configured concurrency limit.
- Workers capture stdout and stderr independently and stream bounded, sequenced output to the controller. Output transport must never block child-process pipe draining or execution.
- Both controller and worker use SQLite from the first implementation. The controller is authoritative for task/run/worker state; the worker stores enough local execution and delivery state to recover safely after process restart.
- Local RunWisp execution behavior remains unchanged.

## Repository boundaries

The worker is a distinct binary, but it should live inside the existing Go module and the `apps/runwisp` import tree so it can legally reuse selected `internal` packages under Go's `internal` visibility rules. Initial layout:

```text
apps/runwisp/
  cmd/runwisp/                 # existing controller/daemon CLI
  cmd/runwisp-worker/          # separate runwisp-worker binary entry point
  internal/
    worker/                    # worker agent, connection, heartbeat, lifecycle
    controller/                # controller-side worker registry/dispatch/monitoring
    generated/protocol/        # generated from packages/asyncapi
    executor/                  # existing local executor; reuse only after dependency audit
    runtime/                   # controller scheduler; worker must not import
    station/                   # existing optional station integration; worker must not import
    storage/                   # existing controller persistence
packages/asyncapi/
  asyncapi.yaml                # protocol source of truth
```

The worker must not import `internal/runtime` or `internal/station`, and must not run a scheduler. Do not pull in Docker Compose orchestration. Inspect executor dependencies before reuse; if the existing executor carries controller/runtime concerns, create a small worker-specific process adapter around the low-level process primitives instead.

Keep the new worker code under `apps/runwisp` rather than a sibling `apps/runwisp-worker`: Go's `internal` import rules otherwise prevent it from importing `apps/runwisp/internal/executor`. The binary remains independently buildable and distributable.

## Protocol direction

Extend `packages/asyncapi/asyncapi.yaml`; it remains the sole source of truth. Regenerate `apps/runwisp/internal/generated/protocol/` using the repository's generator. Never hand-edit generated protocol code.

The existing station protocol is daemon-initiated and has its own session/authentication semantics. Do not silently repurpose station messages or import station implementation into the worker. Add an explicit worker/controller protocol surface with version negotiation and authenticated worker identity. Reuse existing cryptographic primitives only after auditing their trust and key-management assumptions.

The worker protocol uses the `runwisp.worker.v1` WebSocket subprotocol at `/api/v1/worker/ws`, separate from the Station protocol. Authentication uses a unique revocable worker credential in the WSS upgrade Authorization header; credentials never appear in frames or URLs. The Worker protocol covers worker hello, process-incarnation identity, capabilities/concurrency, heartbeat inventory, ping/pong, and graceful goodbye. It also defines concrete execution dispatch, durable acceptance/rejection, started/output/completed events, cancellation, stable run IDs, idempotent acceptance, sequenced output acknowledgements, and bounded output chunks. A WorkerTask is a stable configured definition (name, cron schedule, Bash-compatible script, and assigned Worker); each schedule firing creates a distinct RunID. The Controller evaluates schedules and sends only the concrete run to the Worker, never the schedule.

## Execution lifecycle and recovery

The controller creates the run record before dispatch. Dispatch and acknowledgement are idempotent by stable execution ID. A scheduled trigger observed while the worker is offline becomes a terminal failed run and is never sent later.

On worker boot, the worker identifies the new process incarnation. The controller reconciles executions from the prior incarnation as interrupted/failed; it does not resend them. A socket reconnect within the same worker incarnation must not itself kill or restart child processes.

Exactly-once execution cannot be guaranteed across arbitrary machine and network failures for arbitrary shell commands. The implementation must prefer a visible uncertain/interrupted failure over silently rerunning side effects. No automatic retry of remote executions is introduced by this feature.

## Security

The Controller owns named Worker profiles. An operator registers a profile with a stable Worker ID (for example `worker-postgresbackup-cluster1`) and issues its credential. Configure the worker process with `RUNWISP_WORKER_ID=worker-postgresbackup-cluster1`, `RUNWISP_WORKER_TOKEN=<issued-token>`, and `RUNWISP_CONTROLLER_URL=https://<controller>`. The worker stores durable run state in SQLite at the platform user config directory under `runwisp/workers/<worker-id>/worker.db` by default; set `RUNWISP_WORKER_STATE_PATH` to choose an explicit database path. Keep this file on persistent local storage and protect it as worker state. The worker sends its configured ID both as upgrade metadata (for rejection reporting) and in the authenticated hello frame. The Worker must configure both `RUNWISP_WORKER_ID` and `RUNWISP_WORKER_TOKEN`; the ID in `worker:hello` must match the profile bound to the credential. A profile accepts at most one active session: a second session is rejected without replacing the existing one, and the old session must be offline before another instance can connect. Different Worker IDs may share an IP address. Credentials must be revocable/rotatable. Require authenticated encrypted transport (WSS in production), reject dispatches not authorized for that worker, validate protocol version and payload bounds, and never log credentials. Treat the controller as a privileged remote-code authority: a compromised controller credential can execute commands on the worker. Document this clearly.

## Delivery milestones

1. Align repository directives and document the controller/worker boundary.
2. Extend AsyncAPI with the separate `runwisp.worker.v1` protocol for worker registration, heartbeats, concrete run dispatch, durable acknowledgements, sequenced output, completion, cancellation, and reconciliation. Generate protocol types and validators from the shared spec; add compatibility tests.
3. Add controller SQLite schema/repositories and worker registration/heartbeat lifecycle.
4. Add worker binary, configuration, SQLite recovery, and bounded process executor.
5. Integrate explicit task-to-worker assignment at the existing scheduler dispatch boundary.
6. Implement durable dispatch/result monitoring, missed-trigger failures, restart reconciliation, and Run Now availability enforcement.
7. Add UI worker/task assignment and worker/run observability, then end-to-end and failure-injection tests.

Do not start with UI-only mocks. Persistence, protocol, and crash/reconnect semantics are foundational.
