# Durable Engine operations dashboard

The API serves the read-only dashboard at `/dashboard`. Operational data routes
require the same internal bearer token used by scheduler and recovery calls.

Start the normal API and open `http://127.0.0.1:3000/dashboard`. Select
**Connect token** and enter `INTERNAL_API_TOKEN`. The token is retained only in
the current tab's session storage; it is never bundled into dashboard assets.

The dashboard is deliberately read-only. It provides:

- operational counts and duration signals;
- registered workflow definitions;
- recent and failed executions;
- step attempts and append-only execution history;
- historical executor/lease-owner activity.

Executor activity is derived from persisted attempts. It is not a live worker
heartbeat registry, because serverless invocations may disappear at any time.

Set `DASHBOARD_PUBLIC_ORIGIN` to the trusted HTTPS origin when deploying so
social-preview metadata does not depend on proxy-forwarded host headers.
