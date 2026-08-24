# Implementation milestones

Each milestone must preserve the existing state machines and add tests for every
new persisted transition. Correctness gates precede provider and UI work.

## 1. Architecture baseline

- Review the schema, state machines, lock order, failure table, and guarantees.
- Decide UUID strategy, PostgreSQL version floor, tenancy scope, payload limits,
  and definition format.
- Record accepted design decisions as ADRs.

Exit gate: every transition has a transaction boundary and explicit invariant.

## 2. PostgreSQL foundation

- TypeScript workspace and package boundaries.
- Versioned migrations and repository interfaces.
- Constraint and transaction tests against real PostgreSQL.
- Docker Compose development database.

Exit gate: migrations round-trip and database constraints reject invalid states.

## 3. Durable sequential execution

- Definition registration, execution start/inspect, step materialization.
- Manual run-next endpoint and local bounded executor.
- Atomic completion-to-successor transition and history.

Exit gate: A completes, processes restart, B and C continue without recomputing A.

## 4. Concurrent claiming and leases

- `FOR UPDATE SKIP LOCKED` claim path, attempt rows, fencing tokens, heartbeats.
- Ownership validation on complete/fail.
- Twenty-worker contention and stale-token tests.

Exit gate: unique ownership history and no duplicate logical result commit.

## 5. Crash recovery

- Bounded, concurrency-safe expired-lease recovery endpoint.
- Failure injection at every handler/transaction boundary.

Exit gate: abandoned work is reclaimable and stale workers are fenced.

## 6. Persisted retries

- Immutable per-step retry policy and deterministic delay calculation.
- Due-work scheduler using injected database time in tests.
- Exhaustion and fatal-error transitions.

Exit gate: no worker sleeps and duplicate schedulers create one logical promotion.

## 7. Idempotency

- Start-request fingerprints and stable step keys.
- Database-enforced concurrent deduplication.
- Payment-like example with a unique effect ledger.

Exit gate: duplicate requests/effects resolve to one logical record; limitations
for remote non-idempotent effects are documented and tested.

## 8. Durable timers

- Explicit persisted sleep command and timer identity.
- Scheduler promotion and fake-time tests.

Exit gate: the application can stop for the entire wait and safely resume later.

## 9. External events

- Buffer-before-wait semantics, deduplication, consumption constraints, retention.
- Publish/wait race and duplicate-event tests.

Exit gate: no lost wakeup under either transaction ordering.

## 10. Generic execution adapter

- Stabilize `ExecutionAdapter` and generic HTTP implementation.
- Authenticate dispatch, enforce bounded work, and tolerate duplicate hints.

Exit gate: core has no provider imports and dispatch payloads contain identifiers
only.

## 11. Vercel and Cloudflare adapters

- Verify current provider APIs and limits at implementation time.
- Isolate provider-specific authentication, timeout, and invocation behavior.
- Run the same conformance suite against both adapters.

Exit gate: a sample workflow runs through either provider without core changes.

## 12. Workflow SDK

- Pleasant explicit primitives for step, sleep, and event wait.
- Definition/version validation and deterministic reconstruction rules.
- Clear distinction from ordinary uninterrupted JavaScript execution.

Exit gate: nondeterministic or changed definitions fail visibly rather than
silently corrupting progress.

## 13. Observability and adversarial suite

- Structured logs and vendor-neutral metrics derived from events/current state.
- Queue latency, execution duration, attempts, failures, waits, and expired leases.
- Full failure-injection matrix and invariant checks.

Exit gate: every recovery mechanism is demonstrated automatically.

## 14. Reproducible benchmarks

- Load generators for 1/10/50/100 workers and the specified workflow volumes.
- p50/p95/p99 claim/queue latency, throughput, recovery and scheduler latency,
  database resource use, and duplicate physical execution under injected failure.

Exit gate: scripts and environment are published; no invented results.

## 15. Dashboard, then optional DAGs

- Read-only workflow/execution/history dashboard first.
- DAG validation, cycle rejection, fan-out/fan-in, and dependency resolution only
  after the sequential engine passes correctness and load gates.

Exit gate for DAGs: independent branches execute concurrently and fan-in becomes
READY exactly once after all predecessors complete.

Status: complete. See [Milestone 15](milestone-15.md).
