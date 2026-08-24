# Milestone 10: typed workflow SDK

## Explicit model

The SDK provides `defineWorkflow`, `run`, `sleep`, and `waitForEvent`. These
construct an ordered definition that the engine can recreate from PostgreSQL.
They do not make ordinary async JavaScript durable and do not serialize a stack,
closure, promise, or program counter.

Each invocation still executes one bounded handler. A sleep or event step returns
a private command, persists WAITING state, and exits. A later scheduler or event
delivery makes the successor READY.

## Type flow and schemas

`TypedWorkflowStep<Input, Output>` carries compile-time phantom types. The
builder rejects a sequence when one step's output cannot feed the next step's
input. Event waits expose the concrete envelope:

```typescript
{
  previous: PreviousStepOutput,
  event: { name: string, payload: EventPayload }
}
```

`jsonSchema(id, parser)` adds runtime validation. Input validation happens before
an execution row is created. Invalid input returns `400 VALIDATION_ERROR`. Final
output validation occurs before the result commit; invalid output becomes a
visible failed attempt rather than corrupting the workflow result.

Schema IDs are part of reconstruction metadata. Parsers may normalize their
values, but they must remain deterministic and must not perform external effects.

## Definition reconstruction

Typed definitions persist a canonical descriptor containing:

- Workflow name and version.
- Ordered step names and kinds.
- Required run-step revisions.
- Sleep durations and event names.
- Normalized retry policies.
- Input and output schema IDs.

The exact canonical descriptor is the definition fingerprint. PostgreSQL rejects
a different fingerprint for an existing `(name, version)`. JavaScript source is
not hashed because transpilers and bundlers can alter its text without changing
behavior, while captured values can change behavior without changing source.

Every run step therefore requires an explicit revision. Change the revision—or,
preferably, the workflow version—whenever handler behavior or captured
configuration changes. Keeping the same revision is an explicit compatibility
claim by the author.

Legacy definitions preserve their original persisted format, so the upgrade does
not invalidate existing workflow executions.

## Retry helpers

`fixedRetry()` and `exponentialRetry()` accept readable duration values and
produce the complete immutable core retry policy. The resulting milliseconds,
multiplier, attempt count, maximum delay, and error-name filter are fingerprinted.

## HTTP client

`DurableClient` provides typed workflow start, execution inspection, step
listing, and external-event publishing. It sends the workflow's pinned version,
supports caller idempotency keys, maps timestamps to `Date`, and exposes
structured `DurableClientError` values.

## Compatibility tests

Tests demonstrate compile-time chain rejection, stable fingerprints, fingerprint
changes, API client wire behavior, input validation, typed approval-event flow,
final-output validation, and PostgreSQL rejection of a changed step revision
without a version bump.
