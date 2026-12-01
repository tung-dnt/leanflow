# leanflow and nestflow-js

leanflow and [nestflow-js](https://github.com/tung-dnt/nestflow-js) share one model: a workflow is a set of states, a handler is bound to a transition, and the entity's stored status is the only checkpoint. They differ in how a step is started, in what the library owns, and in when a mistake in a definition is caught.

This page compares leanflow at its first release with nestflow-js at `origin/main` `8f8cad0` (v0.5.6).

## The same ideas under different names

| Concept | nestflow-js | leanflow |
|---|---|---|
| Workflow | `@Workflow` class, built into a registry at Nest boot | `workflow.Definition`, a value checked by `workflow.New` |
| Step trigger | an event name, routed to a handler | a target state: `Run` takes the one transition whose guard holds, and `Advance` takes the named one out of an idle state |
| Handler | `@OnEvent` method | `Transition.Do`, plus `Transition.Commit` for the writes |
| Atomic write | the entity service's `commit` | `Entity.Transition`, which runs `Commit` in the transaction that checks and writes the status |
| Retry | `@WithRetry` | `Transition.Retry` and `Definition.OnError` |
| Persistence contract | `claimTransition`, `commit`, `release` | `workflow.Entity`: `Load`, `Insert`, `Transition`, `Claim` |
| Store | written by the application | `pgstore.Store`, shipped |
| Runner | an adapter: durable Lambda, RabbitMQ, Azure Service Bus, or GCP Pub/Sub | `pgstore.Driver`, which polls PostgreSQL |

## Feature parity

| Feature | nestflow-js | leanflow |
|---|---|---|
| Definition checks | at boot: handlers exist, `onTimeout` events are accepted, event names are unique | at construction: failed state, idle and final overlap, edges out of final states, one initial transition, known targets, joins, negative timeouts and versions |
| Handler timeout | `@OnEvent({ timeout })` aborts the signal and fails the attempt with `HandlerTimeoutException` | `Transition.Timeout` ends the context of `Do` and fails the attempt with `ErrHandlerTimeout` |
| Cancellation | a flag on the row; the next claim, or `heartbeat()`, throws `WorkflowCancelledException` | `Store.Cancel` sets `cancelled_at`; the next step, or the commit of the running step, returns `ErrCancelled` |
| Versioned definitions | `version` on the definition; the application stamps it and reports it through `version(entity)` | `Definition.Version`; `pgstore` stamps it on insert and routes by it |
| Leases | in the application's store; `heartbeat()` renews them | in `pgstore`, on the database clock; no renewal, so a step must end inside four fifths of `LeaseTTL` |
| Idle timeouts | `{ state, timeout, onTimeout }`; the adapter schedules the timeout event | none |
| Idempotent event replay | receipts keyed by event and event ID | none: the compare-and-set on the status refuses a second move instead |
| Transition history and telemetry hooks | `history.record` and `TransitionFact` | one `log.Span` per transition |
| Children and joins | none | `Store.StartChildren` and `Definition.Joins` |
| Broker and Lambda adapters | four | none |
| Crash test in CI | `verify:recovery` (SIGKILL against PostgreSQL) | `just recovery` (SIGKILL against PostgreSQL) |
| Payload validation | Standard Schema validators, and `@nestflow-js/validator-joi` | Go types |

## Where the two behave differently

**A cancel during a step.** In nestflow-js, a handler that never calls `heartbeat()` commits, and the orchestrator throws after the commit. In leanflow, the commit of that step is refused, so the entity stays where it was. leanflow has no heartbeat, so the commit is the first point where it can check.

**A cancelled child.** nestflow-js has no children. In leanflow, a cancelled child counts as finished, so its parent's join does not wait for it forever.

**A handler that ignores its timeout.** Neither runtime can stop a running function. Both count the attempt as failed when the deadline passes. In leanflow, a `Do` that returns nil after the deadline still fails, because the deadline wins.

**An entity of a version that is not registered.** nestflow-js rejects its events with `UnknownWorkflowEventException`, and the broker adapters dead-letter them. leanflow does not lease it at all, and `Driver.Advance` returns `ErrInvalidDefinition`. The entity waits until that version is registered again.

**A zero timeout.** In nestflow-js, `{ seconds: 0 }` aborts every attempt at once. In leanflow, zero means no timeout, and a negative timeout fails `workflow.New`.

## What leanflow leaves out, and why

- **Idle timeouts.** A timeout on an idle state needs a scheduler. In leanflow, that would be a `next_run_at` on idle rows and a timeout transition. It was not part of the first release.
- **Brokers and Lambda.** `pgstore.Driver` polls one PostgreSQL table, so a deployment needs only the database it already has. An adapter would call `RunNow` or `Advance` from a message handler.
- **Receipts.** nestflow-js keys replays by event ID because brokers deliver at least once. leanflow is started by a status, not an event, so the second delivery of a move finds the entity already moved and gets `ErrConflict`.
