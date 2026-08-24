# Milestone 7: durable external events

## Explicit wait model

A workflow handler returns an explicit durable command rather than holding an
open promise:

```typescript
waitForEventStep("wait-for-manager", "manager.approved")
```

The equivalent handler primitive is `return ctx.waitForEvent("manager.approved")`.
The invocation ends once the wait is persisted; no resident worker is needed.

The event output passed to the successor is:

```json
{
  "previous": { "approvalStatus": "pending" },
  "event": { "name": "manager.approved", "payload": { "approvedBy": "Maya" } }
}
```

## Publish API

```text
POST /v1/executions/:executionId/events/:eventName
Content-Type: application/json

{"payload":{...},"deduplicationKey":"provider-delivery-id"}
```

The key is scoped to workflow execution and event name. Replaying the same key
and payload returns the original event with `reused: true`; changing the payload
for an existing key returns `409 CONFLICT`. New events return HTTP 201 and exact
replays return HTTP 200.

## Buffer-before-wait transaction

Both publishing and entering a wait lock rows in workflow, step, event order.
This makes both race orderings safe:

1. If the wait commits first, publishing consumes the event and completes the
   waiting step in the same transaction.
2. If publishing commits first, the event remains unconsumed. Entering the wait
   locks and consumes the oldest matching buffered event instead of parking.

One event can be assigned to only one step, and one waiting step can consume only
one event, enforced by unique database constraints. Completing the waiting step,
activating its successor (or completing the workflow), and appending history all
commit atomically.

## Crash and duplicate behavior

- A crash before the transaction commit leaves no visible partial wait or event
  consumption; the operation can be retried.
- A crash after commit sees the durable result on retry.
- Concurrent publishers with one delivery key produce one logical event.
- Events arriving while no matching waiter exists are durable buffered rows.
- A waiting step has no execution lease and therefore is ignored by lease
  recovery.

The engine does not yet delete buffered events automatically. Production users
should set a retention policy appropriate to payload sensitivity and storage
limits; automated retention is intentionally deferred until its audit/history
policy is specified.

## Approval example

`approval-demo` runs:

```text
prepare-document -> wait-for-manager -> publish-document
```

The integration suite covers wait-then-publish, publish-before-wait, twenty
publish/wait races, twenty concurrent duplicate deliveries, payload conflicts,
and the HTTP endpoint. The no-lost-wakeup invariant is checked from persisted
step and event rows.
