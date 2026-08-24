# Execution model

## Deterministic progress

A workflow definition contains an ordered list of stable, uniquely named steps.
The engine persists one `step_executions` row per logical step when an execution
starts. The handler for a claimed step receives only its persisted input and
attempt context. Once the result commits, later steps read the stored result;
normal restarts never recompute a completed step.

The engine does not suspend and serialize a JavaScript call stack. SDK syntax may
eventually resemble `ctx.step`, `ctx.sleep`, and `ctx.waitForEvent`, but those
operations compile or interpret into explicit persisted commands. Replay must be
deterministic from the immutable definition and history.

## Workflow state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: start transaction
    PENDING --> RUNNING: first step becomes READY
    RUNNING --> WAITING: active step waits for timer/event
    WAITING --> RUNNING: timer/event promotes step
    RUNNING --> COMPLETED: final step completes
    RUNNING --> FAILED: step exhausts retries / fatal error
    WAITING --> FAILED: fatal resumption error
    PENDING --> CANCELLED: cancel
    RUNNING --> CANCELLED: cancel
    WAITING --> CANCELLED: cancel
    COMPLETED --> [*]
    FAILED --> [*]
    CANCELLED --> [*]
```

Workflow status is derived transactionally from step progression but persisted
for efficient queries. `RUNNING` includes executions with READY, RUNNING, or
RETRY_SCHEDULED work. `WAITING` means no work is immediately dispatchable because
the logical execution awaits a durable timer or external event.

## Step state machine

```mermaid
stateDiagram-v2
    [*] --> PENDING: execution materializes steps
    PENDING --> READY: predecessors complete / first step starts
    READY --> RUNNING: atomic lease claim
    RUNNING --> COMPLETED: fenced result commit
    RUNNING --> RETRY_SCHEDULED: retryable failure
    RUNNING --> FAILED: fatal error / attempts exhausted
    RUNNING --> READY: lease expires and recovery requeues
    RUNNING --> WAITING: durable sleep or event wait persisted
    RETRY_SCHEDULED --> READY: next_attempt_at is due
    WAITING --> READY: wake_at is due / event consumed
    COMPLETED --> [*]
    FAILED --> [*]
```

`PENDING` steps are not claimable. Only `READY` steps may be claimed. A retry or
recovery increments the attempt only on the next successful claim, not when it is
scheduled. A recovered abandoned attempt is recorded as `ABANDONED`.

## Core operations

### Start execution

In one transaction:

1. Resolve the immutable workflow definition version.
2. Insert the workflow execution using the client idempotency key.
3. Materialize step rows with stable logical idempotency keys.
4. Mark the first step READY and the workflow RUNNING.
5. Append `WORKFLOW_STARTED` and `STEP_READY` events.

If the uniqueness constraint conflicts, return the existing execution after
checking that the request fingerprint is compatible. Reusing one key for a
different request is a conflict, not a silent success.

### Claim work

Conceptual PostgreSQL operation:

```sql
BEGIN;
WITH candidate AS (
  SELECT id
  FROM step_executions
  WHERE status = 'READY'
    AND (next_attempt_at IS NULL OR next_attempt_at <= clock_timestamp())
  ORDER BY created_at, id
  FOR UPDATE SKIP LOCKED
  LIMIT 1
)
UPDATE step_executions AS s
SET status = 'RUNNING',
    attempt = s.attempt + 1,
    lease_owner = $worker_id,
    lease_token = $new_random_token,
    lease_expires_at = clock_timestamp() + $lease_duration,
    started_at = COALESCE(s.started_at, clock_timestamp()),
    updated_at = clock_timestamp()
FROM candidate
WHERE s.id = candidate.id
RETURNING s.*;
-- Insert step_attempts and STEP_CLAIMED in the same transaction.
COMMIT;
```

`FOR UPDATE SKIP LOCKED` lets competing workers select distinct unlocked rows
without waiting behind a busy worker. The row lock and conditional update make
the claim atomic. `SKIP LOCKED` is suitable for a queue but provides no fairness;
the ordered scan and bounded batch sizes reduce starvation, which must be
measured under sustained load.

### Run and complete

The database transaction ends before handler execution. The worker may heartbeat
by conditionally extending the lease where status, owner, token, and expiry still
match. To complete, it begins a new transaction, locks the step, and verifies:

```text
status = RUNNING
lease_owner = caller
lease_token = caller token
lease_expires_at > database current time
workflow is not terminal
```

It then stores output, marks the attempt and step successful, clears lease fields,
appends `STEP_COMPLETED`, and either makes exactly one successor READY or marks the
workflow COMPLETED. All changes commit together. A late worker receives a stale
lease result and must discard its output.

### Retry

On a retryable error, a fenced failure transaction stores the error and computes
`next_attempt_at` from the persisted policy:

```text
delay = min(max_delay, initial_delay * multiplier^(attempt - 1))
next_attempt_at = database_now + delay (+ optional bounded jitter)
```

It marks the step `RETRY_SCHEDULED`, clears the lease, updates the attempt, and
appends events. A scheduler promotes due rows to READY in small transactional
batches using row locks and `SKIP LOCKED`. No process sleeps for the delay.

### Durable timer

A handler returns an explicit sleep command. Its fenced transaction stores
`wake_at`, changes the step and workflow to WAITING, clears the lease, and appends
history. A scheduler later atomically changes the step to READY only if it remains
WAITING with the same timer identity. Duplicate scheduler invocations find no
eligible row after the first commit.

### External event

The chosen policy is **buffer-before-wait**: an event may arrive before a workflow
waits. Publishing inserts a deduplicated event. In the same transaction it locks
the matching waiting step, if present, assigns the event to that step, and makes
the step READY. When a step begins waiting, it performs the symmetric operation:
it first locks and consumes the oldest matching unconsumed event, or becomes
WAITING if none exists. Lock ordering is documented and consistent: workflow
execution, step, then external event.

One wait consumes at most one event; one event resumes at most one wait. Event
retention and maximum buffered-event counts must be configured to prevent
unbounded storage.

### Cancellation

Cancellation locks the workflow row, changes it to CANCELLED, and appends an
event. READY/PENDING/WAITING steps become FAILED or a future dedicated CANCELLED
step state. A currently running physical handler cannot always be stopped, but
its later completion is rejected because the workflow is terminal. External
side effects already produced cannot be rolled back by the engine.

## Event ordering

`workflow_events.id` defines database commit order for history reads. It is not a
global causal timestamp across external systems. Consumers paginate by `id`, not
`created_at`. Events are append-only; corrections are represented by later events.

