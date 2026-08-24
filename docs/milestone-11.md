# Milestone 11: history and observability

## Canonical history

Every state transition already commits an append-only `workflow_events` row in
the same transaction as its state change. The new public read surface is:

```text
GET /v1/executions/:executionId/history?after=<event-id>&limit=100
```

Events are ordered by the PostgreSQL identity `id`, which is returned as a string
to avoid JavaScript integer precision loss. `nextCursor` is the last returned ID
only when another row exists. Page size is limited to 200.

The cursor is an ordering boundary, not a frozen snapshot across requests. Events
committed while a caller paginates can appear on later pages, but an ID cannot be
returned twice when the caller advances with `nextCursor`.

History payloads are recursively stripped of lease, wait, timer, and event-wait
tokens. New claim events no longer persist the lease token at all. Workflow
inputs and arbitrary handler outputs are not added to structured logs.

## Metrics snapshot

The authenticated vendor-neutral JSON endpoint is:

```text
GET /internal/metrics
Authorization: Bearer <internal-token>
```

It runs in one read-only repeatable-read PostgreSQL transaction and returns:

- Workflow counts by status plus active, waiting, completed, and failed totals.
- Step counts by status plus READY, RUNNING, WAITING, retry-scheduled, and failed totals.
- Total attempts, retries, failed attempts, abandoned attempts, and expired leases.
- Count, minimum, average, p50, p95, p99, and maximum milliseconds for execution,
  queue, and attempt duration.

Definitions:

- Active workflow: current status `PENDING` or `RUNNING`.
- Retry: a persisted attempt whose attempt number is greater than one.
- Expired lease: committed `STEP_LEASE_EXPIRED` history event.
- Execution duration: workflow `created_at` to terminal `completed_at`.
- Queue latency: latest committed `STEP_READY` before an attempt to its `claimed_at`.
- Attempt duration: attempt `claimed_at` to `finished_at`.

These are database-lifetime aggregates and current gauges, not precomputed time
series or per-second rates. Prometheus, OpenTelemetry, Datadog, or another system
can scrape/translate the stable JSON without the engine importing a vendor SDK.

## Structured logs

`EngineOptions.logger` accepts a small `StructuredLogger`. Records contain:

```json
{
  "event": "step.transition",
  "workflow_id": "...",
  "step_id": "...",
  "attempt": 1,
  "status": "COMPLETED",
  "timestamp": "..."
}
```

The production API writes these records as newline-delimited JSON. Logger
exceptions are caught and ignored: losing logs must never roll back, fail, or
duplicate a durable transition. PostgreSQL history remains canonical.

## Verified invariants

Tests paginate with a two-event page size and compare every returned ID to raw
database order. They verify no duplicates, legacy token redaction, one claim
event per attempt, one completion event per completed step, metric authentication,
nonzero latency distributions, retry/failure/expired-lease counts, structured
identifiers, and continued execution when the logger throws.
