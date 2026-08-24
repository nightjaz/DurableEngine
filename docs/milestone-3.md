# Milestone 3: automatic failure recovery

## Recovery invocation

Recovery is a stateless, bounded database operation. It can be invoked in either
of two ways:

- A scheduler sends `POST /internal/recovery/leases` with an internal bearer token.
- A cron job or scheduled function runs `pnpm recover` with `DATABASE_URL` and an
  optional `RECOVERY_BATCH_SIZE` from 1 to 1000.

Neither path keeps a local cursor. Every invocation asks PostgreSQL for currently
expired leases and may safely overlap another invocation. The HTTP path requires
an `INTERNAL_API_TOKEN` of at least 32 characters and uses constant-time token
comparison after length validation. Production deployments must store it in the
provider's secret manager and rotate it independently of public API credentials.

Example local invocation:

```bash
DATABASE_URL=postgres://durable:durable@localhost:5432/durable_engine \
RECOVERY_BATCH_SIZE=100 pnpm recover
```

Example scheduled HTTP request:

```text
POST /internal/recovery/leases
Authorization: Bearer <internal-token>
Content-Type: application/json

{"limit":100}
```

The response contains an invocation ID and recovered count. Repeating the call
after all expired rows were processed returns zero.

## Transaction and concurrency behavior

One recovery transaction selects a bounded batch of expired RUNNING rows with:

```sql
SELECT ...
FROM step_executions
WHERE status = 'RUNNING'
  AND lease_expires_at <= clock_timestamp()
ORDER BY lease_expires_at, id
FOR UPDATE SKIP LOCKED
LIMIT $1;
```

For each locked row, the same transaction marks its current `step_attempts` row
`ABANDONED`, changes the logical step to READY, clears lease fields, and appends
`STEP_LEASE_EXPIRED` plus `STEP_READY`. A competing recovery call skips the lock.
After commit the row is no longer RUNNING, so later calls cannot recover it again.

Ten simultaneous recovery invocations have been tested against twenty expired
tasks. Their recovered counts sum to twenty, every attempt is ABANDONED, every
affected step is READY, and exactly twenty expiry events exist.

## Crash-boundary results

| Injected boundary | Persisted state after crash | Expected recovery |
| --- | --- | --- |
| After claim, before handler | RUNNING attempt with no handler work | Expire, mark ABANDONED, retry as next attempt |
| During handler | RUNNING; partial in-memory work is lost | Expire and retry from persisted input |
| After side effect, before acknowledgement | RUNNING; external effect may exist | Retry; effect can duplicate without receiver idempotency |
| After handler return, before result commit | RUNNING with no persisted output | Expire and recompute handler |
| After result commit, before acknowledgement | Step COMPLETED and successor READY | Do not recover or recompute completed step |

The test harness uses `SimulatedWorkerCrash`. Unlike a normal handler error, this
exception deliberately leaves the lease RUNNING to model abrupt process death.
Boundary hooks do not participate in production correctness and hold no durable
state.

## Guarantees and limitations

Recovery guarantees that an expired logical step becomes claimable again once,
even with overlapping recovery invocations. The new lease token fences the old
worker from committing a result.

Recovery cannot determine whether a crashed worker already changed an external
system. The adversarial suite intentionally produces two rows for an unprotected
side effect in the crash-after-effect window. Handlers must pass the stable step
idempotency key to external APIs or use a database-enforced effect ledger.

Liveness requires recurring invocation by the deployment scheduler. Missed ticks
delay recovery but do not corrupt state. PostgreSQL unavailability pauses recovery
and the next invocation resumes from authoritative database state.
