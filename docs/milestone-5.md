# Milestone 5: idempotency

## Three idempotency scopes

### Workflow start requests

Clients may send `Idempotency-Key` or `idempotencyKey` when starting a workflow.
If both are supplied they must match. The key is scoped to the immutable workflow
definition ID, and a partial unique PostgreSQL index enforces one logical
execution per `(definition, key)`.

The engine stores a canonical SHA-256 fingerprint of the definition ID and input.
A duplicate request with the same logical JSON returns the existing execution.
Reusing the key with different input returns HTTP 409. JSON object key ordering
does not alter the fingerprint. Keys are limited to 1–256 characters.

### Logical steps

Every step execution receives a stable key:

```text
<workflow-execution-id>:<stable-step-name>
```

The key remains unchanged across claims, crashes, lease recovery, and retry
attempts. PostgreSQL uniqueness constraints prevent two logical rows for the same
step name in one execution.

### Engine-managed effects

A handler can record a logical effect:

```typescript
const charge = await ctx.recordEffect("payment-charge", {
  customerId,
  amount,
  currency
});
```

The ledger key is:

```text
<step-execution-id>:<effect-name>
```

`recordEffect` uses a short transaction that locks the workflow and step,
validates the caller's current unexpired lease token, and inserts into
`step_effects`. Database uniqueness constraints enforce one record. Identical
concurrent calls return the same effect ID; a repeated name with a different
canonical payload is rejected as a conflict. Only the first insertion appends
`STEP_EFFECT_RECORDED`.

## Payment-like crash scenario

The `payment-demo` workflow records `payment-charge` and returns the ledger row ID
as `paymentId`. The adversarial test executes this sequence:

```text
worker claims charge-payment
-> payment ledger row commits
-> worker crashes before step result commit
-> lease expires
-> recovery marks attempt 1 ABANDONED
-> replacement worker claims attempt 2
-> recordEffect returns the existing payment row
-> step and workflow complete
```

The final workflow output contains the original payment ID, `step_effects` has one
row, and history has one `STEP_EFFECT_RECORDED` event.

Twenty workers concurrently recording the same effect have also been tested:
one creates the row and nineteen receive it as reused. A stale lease token cannot
write an effect after ownership changes.

## HTTP example

```bash
curl -X POST http://localhost:3000/v1/workflows/payment-demo/executions \
  -H "content-type: application/json" \
  -H "Idempotency-Key: checkout-request-42" \
  -d '{"input":{"customerId":"customer-7","amount":4200,"currency":"USD"}}'
```

Repeating that exact request returns the same workflow execution. Reusing
`checkout-request-42` with a different amount returns a conflict.

## What this does not guarantee

The engine does not magically guarantee exactly-once execution of arbitrary
external side effects.

The effect ledger gives exactly one PostgreSQL logical record. If a handler calls
a remote payment provider and then records the ledger row, it can still crash
between those two operations. The remote charge may repeat. Correct integrations
must pass `ctx.idempotencyKey` or the effect's stable key to a provider that
supports idempotency, or use a transactional outbox plus receiver-side
deduplication.

The engine also cannot roll back a remote effect after cancellation or a database
failure. Its guarantee ends at the PostgreSQL transaction boundary.

## Verified invariants

- Twenty concurrent duplicate HTTP starts return one execution ID.
- A duplicate start with different input returns a conflict.
- Body/header idempotency keys cannot disagree.
- Twenty identical concurrent effect writes produce one row.
- Effect-name reuse with different input returns a conflict.
- Stale workers cannot write engine-managed effects.
- Crash-after-effect recovery completes using the original effect ID.
- Database constraints, rather than application pre-checks, decide uniqueness.
