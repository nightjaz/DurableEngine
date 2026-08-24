# Milestone 14: read-only operations dashboard

The API now serves an integrated dashboard at `/dashboard`. It uses the same
deployment and origin as the engine, avoiding cross-origin configuration and
keeping the internal bearer token away from a separately hosted frontend.

## Views

- **Overview** shows active, waiting, completed, and failed workflow counts,
  attempt health, queue latency, expired leases, and recent executions.
- **Workflows** shows registered versions, step counts, execution totals,
  active executions, and failures.
- **Executions** provides a bounded ledger with workflow, status, start time,
  and current duration. It supports workflow and failure filtering.
- **Execution details** combines the durable step state, attempt/error data,
  and up to 200 redacted append-only history events.
- **Failed** isolates executions requiring investigation.
- **Executors** aggregates persisted attempt owners and outcomes. It is
  explicitly historical rather than pretending ephemeral workers maintain a
  reliable presence channel.

## Security boundary

Operational queries live under `/internal/dashboard/*` and use constant-time
bearer-token authentication. List limits are capped at 200. The browser stores
the supplied token in tab-scoped `sessionStorage`, not source code or durable
browser storage.

Static assets use a restrictive Content Security Policy, disable framing, set
`nosniff`, and send no referrer. History continues to recursively redact lease,
timer, and event-wait fencing tokens before it reaches the dashboard.

## Query model

Read APIs were added to the core store boundary instead of importing PostgreSQL
inside the UI. The PostgreSQL adapter uses bounded, parameterized queries for
definition summaries, recent executions, status/workflow filters, and executor
activity. No dashboard action mutates workflow state.

## Deployment note

This phase is kept with the local/API deployment because the project does not
yet have a hosted engine endpoint, hosted PostgreSQL configuration, or
production internal token. Publishing the static shell alone would create a
nonfunctional dashboard and would encourage exposing an internal secret to an
untrusted origin.
