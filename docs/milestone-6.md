# Milestone 6: durable timers

## Explicit sleep model

The engine does not serialize a JavaScript stack or keep a promise alive for an
hour. A handler returns an explicit command:

```typescript
step("follow-up-delay", (_input, ctx) => ctx.sleep("24h"))
```

The SDK also provides a concise dedicated step:

```typescript
sleepStep("follow-up-delay", "24h")
```

`ctx.sleep()` returns immediately. The handler must return that command; code
written after an `await ctx.sleep()` cannot be resumed as an arbitrary JavaScript
continuation. A private runtime symbol distinguishes the command from ordinary
JSON output.

Supported duration units are `ms`, `s`, `m`, `h`, and `d`, with a range from one
millisecond through 365 days. Duration parsing is deterministic and covered by
unit tests.

## Scheduling transaction

After a worker claims the sleep step and its handler returns the command, the
engine locks the workflow and step and verifies the current unexpired lease token.
In one transaction it:

1. Changes the step from RUNNING to WAITING.
2. Persists `wake_at` using PostgreSQL time plus the duration.
3. Assigns a random `timer_token`.
4. Clears the execution lease.
5. Marks the physical attempt SUCCEEDED because it persisted the wait command.
6. Changes the workflow to WAITING.
7. Appends `STEP_TIMER_SCHEDULED` and `WORKFLOW_WAITING`.

The serverless invocation then ends. No worker, local timer, open request, or
in-memory cursor remains active.

## Wake transaction

The shared scheduler handles both retry promotion and timer wake-up. It can run as
`pnpm schedule`, or a provider scheduler can call:

```text
POST /internal/scheduler/timers
Authorization: Bearer <internal-token>
Content-Type: application/json

{"limit":100}
```

`TIMER_BATCH_SIZE` controls the one-shot command's bounded timer batch. Tests may
inject a cutoff; production uses PostgreSQL `clock_timestamp()`.

The scheduler finds due WAITING steps and locks workflow rows in deterministic
wake order with `FOR UPDATE ... SKIP LOCKED`. It then locks each step, rechecks
status, token, and due time, and atomically:

1. Marks the timer step COMPLETED and clears timer fields.
2. Copies the timer input to its output.
3. Appends `STEP_TIMER_FIRED` and `STEP_COMPLETED`.
4. Makes the successor READY and the workflow RUNNING, or completes the workflow
   directly if the timer is its final step.

The sleep handler is not rerun when the timer fires. Dispatching the successor is
a separate availability action; persisted READY state remains authoritative.

## Race handling

- Two schedulers: the first locks the workflow; the other skips it or later sees
  that the timer is no longer WAITING.
- Scheduler at the exact boundary: due comparison and state recheck use one
  authoritative cutoff, so the timer is either untouched or fired once.
- Worker crashes before timer commit: its execution lease eventually expires and
  the sleep step is reclaimed.
- Worker crashes after timer commit: the step remains WAITING; lease recovery does
  not touch it and the timer scheduler later fires it.
- Scheduler crashes before commit: the transaction rolls back and a later tick
  sees the timer.
- Scheduler crashes after commit: duplicate invocation sees a completed timer and
  cannot create a second logical resume.

## Verified scenario

The `timer-demo` workflow executes:

```text
prepare -> sleep 1 minute -> follow-up
```

Tests execute `prepare`, persist the sleep, construct a completely new engine,
verify that a scheduler tick one millisecond early does nothing, wake at the exact
timestamp, and complete `follow-up`. During the wait there are no RUNNING steps.

Ten overlapping schedulers have also been tested against twenty due timers. Their
woken counts sum to twenty, no WAITING/RUNNING timer remains, and exactly twenty
`STEP_TIMER_FIRED` events exist.
