# Milestone 2: concurrent claiming and leases

## Atomic claim

Each claim is a short PostgreSQL transaction:

1. Select one `READY` `step_executions` row ordered by creation time and ID.
2. Lock it using `FOR UPDATE OF se SKIP LOCKED`.
3. Change it to `RUNNING`, increment `attempt`, and assign a random UUID lease
   token, worker ID, and database-computed expiry.
4. Insert the corresponding `step_attempts` ownership row.
5. Append `STEP_CLAIMED` and commit.

The row lock makes selection and mutation atomic. `SKIP LOCKED` means a competing
worker does not wait behind a row another worker is claiming; it immediately
looks for another READY row. This is appropriate queue behavior, though it does
not promise perfect fairness under sustained contention.

The engine can claim within one workflow for the manual `run-next` API, or across
all workflows for a worker pool. Dispatch never grants ownership—the committed
database lease does.

## Ownership and fencing

`lease_owner` is operational identity. `lease_token` is the fencing token and is
new for every claim, even if a worker name is reused. Completion, failure, and
heartbeat use conditional database updates requiring:

```text
status = RUNNING
lease_token = supplied token
lease_expires_at > PostgreSQL clock_timestamp()
```

Completion locks the workflow before the step, validates the lease with database
time, stores the result, marks the attempt `SUCCEEDED`, clears current lease
fields, and activates the successor in one transaction. A stale worker receives
a conflict and cannot publish its result.

While a handler is active, the engine renews its lease every third of the lease
duration. Heartbeats improve liveness only; correctness never depends on the
local timer. If the process disappears, heartbeats stop and persisted expiry is
still authoritative.

## Expired lease requeue

A recovery batch selects expired RUNNING rows with `FOR UPDATE SKIP LOCKED`.
For each locked row it:

1. Marks the matching attempt `ABANDONED`.
2. Clears the current lease and changes the logical step to `READY`.
3. Appends `STEP_LEASE_EXPIRED` and `STEP_READY` in the same transaction.

Concurrent recovery calls skip each other's locked rows. The next claim increments
the attempt and receives a different token. An old worker may still physically
run, but its token is fenced from completion.

## Verified concurrency cases

The PostgreSQL integration suite proves:

- One READY step produces exactly one winner among 20 simultaneous workers.
- Twenty simultaneous workers claim twenty distinct READY jobs.
- Every claim has one unique token and durable attempt-history row.
- An expired first attempt becomes `ABANDONED` and a replacement becomes attempt 2.
- The first token cannot complete after reassignment.
- A current token can heartbeat and complete.
- Existing restart durability and start-idempotency behavior still passes.

## Remaining boundary

This milestone provides the concurrency-safe recovery primitive. Milestone 3
builds the scheduled/serverless invocation and adversarial crash suite on top of
it without changing the lease invariants above. See
[Milestone 3](milestone-3.md) for the completed recovery surface and tests.
