# Execution guarantees

## Guarantees

Subject to PostgreSQL durability and a deployment that continues invoking the
scheduler/recovery paths, the engine provides:

- Durable workflow, step, attempt, timer, event, and history state.
- At-least-once physical step execution after a step becomes READY.
- At most one current database lease for a logical step.
- Fenced logical result publication by the current unexpired lease token.
- No recomputation of a successfully persisted completed step during normal
  engine recovery.
- Atomic activation of a sequential successor with predecessor completion.
- Automatic recovery of work whose lease expires.
- Persisted retry timing without a sleeping process.
- Durable timers and event waits without a resident worker.
- Database-enforced deduplication for scoped workflow starts and external events.
- Append-only, ordered-per-database workflow transition history.
- Provider independence at the execution adapter boundary.

Liveness depends on eventual PostgreSQL availability, at least one compatible
worker, correct workflow code, and recurring scheduler/recovery invocations.

## What this project does NOT guarantee

- Exactly-once physical execution.
- Exactly-once arbitrary external side effects.
- Rollback of an external effect after a crash or cancellation.
- Immediate cancellation of code already running in a serverless invocation.
- Fair queue ordering under all contention patterns.
- Infinite serverless execution time.
- Progress while PostgreSQL is unavailable.
- Zero-downtime database failure without suitable PostgreSQL infrastructure.
- Arbitrary JavaScript stack, closure, or continuation serialization.
- Compatibility of a changed handler with historical inputs unless the developer
  versions definitions and code correctly.
- A globally causal event order spanning PostgreSQL and external systems.

## Idempotency contract

The engine gives every logical step a stable idempotency key and preserves it
across attempts. A handler that calls an external system should pass that key to
an idempotent external API. When the side effect is in the same PostgreSQL
database, it should write the effect and an idempotency record in one transaction
with a unique constraint. For non-idempotent remote systems, duplicate effects
remain possible in the crash-after-effect-before-result-commit window.

An optional transactional outbox can guarantee that an intent is recorded once
in PostgreSQL, but delivery and the receiver still need deduplication. The engine
must never describe this as magical end-to-end exactly-once behavior.

For effects represented entirely by the engine's PostgreSQL ledger,
`ctx.recordEffect(name, payload)` provides one logical record per step and effect
name. It validates the current lease, fingerprints the payload, and resolves
concurrent identical calls to the same row. This does not extend the PostgreSQL
transaction boundary around an arbitrary remote payment, email, or webhook API.

## Consistency contract

API reads are consistent with committed PostgreSQL state at the time of their
query. A response timeout is ambiguous; clients retry mutations with the same
idempotency key. History and current state change in the same transaction, so a
committed state transition has its corresponding event.

## Security boundary

Public calls require tenant-aware authentication and authorization. All unique
keys and lookups will need a tenant scope before multi-tenancy is implemented.
Executor endpoints require short-lived service credentials, validate payload
size/schema, and never trust a provider-supplied workflow result without lease
fencing. Secrets are referenced through a secret provider and are not persisted
in workflow inputs, outputs, errors, or events. Sensitive values must be redacted
from structured logs.

Tenant identity is not present in the preliminary schema, so the proposal is not
yet suitable for an untrusted multi-tenant hosted service. Adding `tenant_id` to
all aggregate roots, foreign keys, uniqueness constraints, and access paths is a
prerequisite for that deployment model.
