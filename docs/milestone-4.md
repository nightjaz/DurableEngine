# Milestone 4: persisted retries

## Policy

Each step may define an immutable retry policy:

```typescript
{
  maxAttempts: 3,
  initialDelayMs: 2_000,
  multiplier: 2,
  maxDelayMs: 30_000,
  retryableErrorNames: ["TransientError"]
}
```

The policy is stored against the immutable workflow definition and copied onto
each new step execution. Registering the same workflow name and version with a
different policy is rejected. Existing executions therefore do not change when
application defaults or a later workflow version changes.

`maxAttempts` is the maximum reported handler attempt considered by retry
scheduling. An omitted or empty `retryableErrorNames` list allows every reported
handler error; a non-empty list matches JavaScript `Error.name` exactly. Abrupt
worker disappearance is handled by lease recovery rather than the handler-error
filter.

## Failure transaction

A worker reports handler failure using its current lease token. While holding the
workflow and step locks, PostgreSQL validates that the lease remains current and
unexpired. The engine marks the physical attempt FAILED and then chooses one of
two logical transitions:

- Retryable with attempts remaining: step becomes `RETRY_SCHEDULED`, workflow
  remains RUNNING, and `next_attempt_at` is persisted.
- Non-retryable or exhausted: step and workflow become FAILED.

`STEP_FAILED` is appended for every reported failed attempt.
`STEP_RETRY_SCHEDULED` is appended only when another attempt was scheduled. State,
attempt history, error, timestamp, and events commit in one transaction.

## Backoff calculation

For failed attempt `n`:

```text
delay = min(maxDelayMs, round(initialDelayMs * multiplier^(n - 1)))
next_attempt_at = authoritative_now + delay
```

Production uses PostgreSQL time. Tests inject a clock only into retry scheduling,
never lease ownership. The deterministic suite verifies:

```text
attempt 1 fails -> 2 seconds
attempt 2 fails -> 4 seconds
attempt 3 succeeds
```

No process sleeps during either delay.

## Stateless scheduler

Due work can be promoted by:

- `pnpm schedule` with `DATABASE_URL` and optional `RETRY_BATCH_SIZE`.
- `POST /internal/scheduler/retries` with the internal bearer token.

The scheduler selects bounded due rows using `FOR UPDATE SKIP LOCKED`, changes
each from `RETRY_SCHEDULED` to `READY`, clears `next_attempt_at`, and appends
`STEP_READY` in one transaction. Dispatch/execution is separate; READY remains
authoritative even if a wake-up request is lost.

Example one-shot scheduler call:

```bash
DATABASE_URL=postgres://durable:durable@localhost:5432/durable_engine \
RETRY_BATCH_SIZE=100 pnpm schedule
```

Example HTTP invocation:

```text
POST /internal/scheduler/retries
Authorization: Bearer <internal-token>
Content-Type: application/json

{"limit":100}
```

Concurrent scheduler invocations are safe. Ten simultaneous invocations have
been tested against twenty due retries; their promoted counts sum to twenty and
exactly one retry-ready event exists per affected step.

## Tested invariants

- The workflow remains RUNNING while a retry is scheduled.
- Work is not claimable before `next_attempt_at`.
- Backoff grows deterministically and respects the maximum delay.
- A non-matching error class fails immediately.
- The final allowed failure exhausts the policy exactly once.
- A policy cannot change under an existing workflow version.
- Duplicate scheduler invocations produce one logical promotion.
- Scheduler HTTP calls require internal authentication.
