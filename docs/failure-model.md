# Failure and concurrency model

## Assumptions

- Processes may stop at any instruction without cleanup.
- Requests and dispatches may be lost, delayed, reordered, or duplicated.
- Network timeouts are ambiguous: the operation may have committed.
- PostgreSQL transactions are atomic and constraints/row locks behave correctly.
- PostgreSQL can be unavailable; progress pauses until it returns.
- Workers do not share reliable clocks or persistent local storage.
- External services are outside the engine's transaction boundary.

## Lease model

A lease is a renewable, time-bounded right to commit one step result. It is not a
distributed mutex around the external handler. After expiry, a new worker may run
while the old worker is still executing. A random per-claim `lease_token` is the
fencing token: owner names can be reused, tokens cannot.

Recovery selects expired RUNNING rows in bounded batches with `FOR UPDATE SKIP
LOCKED`. Holding the row lock, it rechecks expiry using database time, marks the
attempt ABANDONED, clears lease fields, transitions the step to READY, and appends
`STEP_LEASE_EXPIRED` plus `STEP_READY`. Two recovery invocations cannot recover
the same current lease because only one can lock and transition the row.

Lease duration must exceed ordinary database round-trip variation. Long handlers
heartbeat well before expiry. If heartbeat is unavailable or unreliable, handlers
must be bounded below the lease duration and still tolerate overlap.

## Failure boundaries

| Failure point | Persisted state | Recovery and consequence |
| --- | --- | --- |
| Before claim commits | READY | Another worker claims it |
| After claim commit, before handler starts | RUNNING with lease | Lease expires; recovery requeues |
| During handler | RUNNING with lease | Heartbeat retains ownership or expiry permits overlap and retry |
| After external side effect, before result commit | RUNNING with lease | Step may run again; external idempotency key is required |
| During completion transaction | Old or new state atomically | Client retries completion and observes committed state or stale lease |
| After result commit, before response | COMPLETED | Retry observes COMPLETED; successor was made READY in same commit |
| After scheduler commit, before dispatch | READY | Later dispatch scan sends another hint |
| After dispatch, before marking anything | READY or RUNNING | Duplicate dispatch is harmless because workers must claim |
| PostgreSQL unavailable | No trustworthy progress | Return retryable errors; do not infer state locally |
| API/executor restart | Database state remains | New invocations continue from persisted state |

## Explicit race conditions and resolutions

### Two workers claim the same READY step

Both scan concurrently. Row locking plus `SKIP LOCKED` permits one to update that
row; the other skips it. Invariant: one current lease row and one attempt number
per claim. Required test: 20 workers claim a fixed set; each lease token and
attempt pair is unique and every claimed row was READY.

### Old worker completes after lease expiry and reassignment

The old and new worker may both physically execute. Completion compares the
opaque lease token and unexpired lease under a row lock. The old token cannot
publish. Invariant: only the current lease may commit a logical result. External
effects still require an idempotency key or transactional outbox/inbox pattern.

### Heartbeat races with recovery

Both conditionally modify the same locked row. If heartbeat locks first and
extends before expiry, recovery's recheck sees a live lease. If recovery locks
first after expiry, it clears the lease and the heartbeat fails. Invariant: a
lease is either renewed or recovered, never both for the same token.

### Completion races with recovery at expiry

Both lock the step. Completion is accepted only if its lease remains unexpired at
the database time checked while holding the lock. Whichever valid transition
commits first makes the other's predicate false. This strict policy can reject a
useful result at the boundary, favoring simple fencing over implicit grace.

### Duplicate start requests

Concurrent inserts share a unique `(definition_id, idempotency_key)` constraint.
The loser loads the winner after conflict and verifies a stored request hash.
Invariant: one logical execution per idempotency scope and request.

### Step completion races with workflow cancellation

Both lock the workflow row before the step row. Cancellation makes the workflow
terminal; completion rechecks it and fails. Consistent lock ordering prevents a
deadlock. A handler may still have made an irreversible effect before cancellation.

### Two schedulers promote the same retry or timer

Due-row scans lock with `SKIP LOCKED`; updates predicate on the old status and due
timestamp. Only one transition/event commits. Dispatch may still duplicate, which
is harmless because claim remains authoritative.

### Event publish races with entering WAITING

Both operations use the same workflow -> step -> event lock order. If publish
wins, the event is buffered and the waiter consumes it. If waiting wins, publish
finds and resumes the waiter. Invariant: no lost wakeup. A database constraint
prevents an event from being consumed by two steps.

### Two events race for one waiting step

The first transaction locking the step assigns one event and moves it to READY.
The second sees no waiting step and remains buffered. Deterministic selection is
by `(created_at, id)` when a waiter chooses an already buffered event.

### Retry scheduling races with a late heartbeat

The failure transaction clears the current token and leaves RUNNING. Any later
heartbeat predicates fail. Retry policy is read from the immutable definition
version, preventing configuration changes from altering an in-flight execution.

### Successor creation/activation races or process crashes

Successor rows are materialized at start. Completion updates the successor to
READY in the same transaction as predecessor completion. There is no gap in which
the predecessor is completed but the successor is forgotten.

### Dispatch storm and provider retry

Many hints can target one READY step. Only one invocation claims it; the rest get
no work or other work. Rate limiting, randomized backoff, and bounded batches
protect availability, but correctness does not depend on single delivery.

### Definition changes during execution

Executions reference an immutable definition ID/version. Publishing a new version
inserts a row rather than mutating the old row. Invariant: an execution's graph,
policies, and stable step names do not change underneath it.

## Deadlock prevention

Transactions lock resources in this order where applicable:

```text
workflow_execution -> step_execution(s by id) -> step_attempt -> external_event
```

Queue scans lock only step rows and do not subsequently lock a workflow row in
reverse order; if the workflow must be updated, the claim design either locks the
workflow first by known ID or uses a single carefully reviewed statement and
retries serialization/deadlock errors. Transactions remain short and never call
external services.

## Isolation level

`READ COMMITTED` plus explicit row locks, conditional updates, and unique/check
constraints is sufficient for the proposed operations and usually offers better
throughput than globally using `SERIALIZABLE`. Multi-row invariant operations
must lock all relevant rows. Serialization failures, deadlocks, and connection
errors are retried with bounded jitter only when the command is idempotent.

## Availability limitations

PostgreSQL is a deliberate single logical dependency. A highly available service
requires appropriate PostgreSQL replication, backup, failover, and connection
pooling. During database unavailability the engine favors safety: it does not run
new unclaimed work and cannot accept authoritative results.

## Required adversarial tests

Every concurrency-sensitive operation needs a regression test. Minimum cases:

1. Twenty workers compete for a fixed READY set.
2. Worker dies before execution, during execution, after effect, before commit,
   and after commit.
3. Heartbeat, completion, and recovery race at lease expiry.
4. Duplicate starts and duplicate external events arrive concurrently.
5. Two schedulers promote the same due retry and timer.
6. Event publication races with entering WAITING.
7. Cancellation races with completion.
8. PostgreSQL disappears before and after ambiguous commit responses.
9. Retry exhaustion produces one terminal workflow transition.
10. Stale lease tokens cannot heartbeat, fail, or complete.

Each test should assert persisted invariants and history, not merely HTTP status.

