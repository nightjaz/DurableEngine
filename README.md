# Durable Engine

An open-source durable workflow engine designed for ephemeral and serverless
compute.

The current implementation provides durable sequential workflows backed by PostgreSQL. A
workflow can run A, restart the entire API process, then run B and C without
recomputing A.

## Implemented

- Explicit TypeScript workflow and step SDK
- Immutable, versioned workflow definitions in PostgreSQL
- Durable workflow and step executions
- Atomic step-completion and successor-readiness transitions
- Append-only execution history
- Start-request idempotency enforced by a partial unique database index
- REST API for starting, inspecting, listing steps, and running one ready step
- Docker Compose PostgreSQL environment
- Restart and concurrent-idempotency integration tests
- Atomic concurrent claiming with `FOR UPDATE SKIP LOCKED`
- Expiring leases, random fencing tokens, and ownership-validated completion
- Durable per-attempt ownership history and active-handler heartbeats
- Concurrency-safe expired-lease requeueing
- Immutable per-step retry policies with error-name filters
- Persisted exponential backoff and scheduler-driven retry promotion
- `Idempotency-Key` support with canonical request fingerprints
- Lease-fenced, database-enforced idempotent step-effect ledger
- Payment-like example that survives crash-after-charge without a second logical charge
- Durable sleep commands with persisted `wake_at` and timer fencing tokens
- Stateless, concurrency-safe timer wake-up with no resident worker
- Explicit durable event waits with buffer-before-wait delivery
- Deduplicated external-event publishing and one-event/one-wait consumption
- Approval workflow example plus publish/wait race coverage
- Provider-neutral `ExecutionAdapter` contract carrying only execution identifiers
- Authenticated one-step executor endpoint and stateless READY-work repair scans
- Local HTTP adapter with bounded timeouts and explicit delivery failures
- Vercel adapter with Deployment Protection automation bypass support
- Cloudflare adapter with public Worker, Access token, and private service-binding modes
- Stateless example deployments for Vercel Functions and Cloudflare Hyperdrive
- Typed workflow builder with explicit run, sleep, and event primitives
- Runtime input/output schemas and compile-time adjacent-step compatibility
- Deterministic definition fingerprints with required handler revisions
- Typed HTTP client for starting, inspecting, and signaling workflows
- Cursor-paginated, token-redacted workflow execution history API
- Vendor-neutral operational snapshot with counts and latency percentiles
- Structured JSON transition logs with workflow, step, and attempt identifiers
- Durable DAG workflows with cycle rejection, concurrent fan-out, deterministic fan-in, and multiple roots

The generic HTTP, Vercel, and Cloudflare execution adapters are implemented.
Expired leases, due retries, and due timers are processed
through bounded stateless commands or authenticated internal endpoints; the
deployment platform is responsible for invoking them on a schedule.

## Quick start

Requirements: Node.js 22+, pnpm 11+, and Docker with Compose.

```bash
pnpm install
docker compose up -d postgres
cp .env.example .env
export DATABASE_URL=postgres://durable:durable@localhost:5432/durable_engine
export INTERNAL_API_TOKEN=development-only-change-this-token-1234
pnpm db:migrate
pnpm dev
```

Start the example workflow:

```bash
curl -X POST http://localhost:3000/v1/workflows/document-pipeline/executions \
  -H "content-type: application/json" \
  -d '{"input":{"document":"A durable document"},"idempotencyKey":"demo-1"}'
```

The `document-dag-demo` example runs `ocr` and `metadata` independently after
`upload`, then releases `merge` exactly once with both stored outputs.

The standard local server immediately dispatches the first bounded step. Use the
returned execution ID to inspect it or manually run further steps during development:

```bash
curl -X POST http://localhost:3000/v1/executions/EXECUTION_ID/run-next
curl http://localhost:3000/v1/executions/EXECUTION_ID
curl http://localhost:3000/v1/executions/EXECUTION_ID/steps
```

The `approval-demo` workflow can park on `manager.approved` without keeping a
worker alive. Publish the event with a caller-stable delivery key:

```bash
curl -X POST http://localhost:3000/v1/executions/EXECUTION_ID/events/manager.approved \
  -H "content-type: application/json" \
  -d '{"payload":{"approvedBy":"Maya"},"deduplicationKey":"approval-1"}'
```

Run the first step, stop the API, restart it, and call `run-next` twice. The first
step remains `COMPLETED` with `attempt: 1`; the remaining steps continue from
their persisted database state.

## Development checks

```bash
pnpm build
pnpm lint
pnpm test
DATABASE_URL=postgres://durable:durable@localhost:5432/durable_engine pnpm test:integration
```

## Benchmarks

The repository includes smoke, standard, and full benchmark profiles covering
1/10/50/100 workers, up to 100,000 workflow steps, deterministic 0%/1%/5%/20%
worker-failure rates, recovery, and retry scheduling. Results are JSON and carry
their environment/configuration metadata. See the [benchmark guide](benchmarks/README.md).

## Operations dashboard

Run the API and open `http://127.0.0.1:3000/dashboard`. Connect the configured
`INTERNAL_API_TOKEN` to inspect metrics, workflows, executions, failures,
executor activity, step attempts, and redacted history. The dashboard is
read-only and served from the engine's own origin.

## Architecture review

- [Overall architecture](docs/architecture.md)
- [Execution and state machines](docs/execution-model.md)
- [Failure and concurrency model](docs/failure-model.md)
- [Guarantees and limitations](docs/guarantees.md)
- [Implementation milestones](docs/milestones.md)
- [Milestone 1 database progression](docs/milestone-1.md)
- [Milestone 2 concurrent claiming and leases](docs/milestone-2.md)
- [Milestone 3 automatic failure recovery](docs/milestone-3.md)
- [Milestone 4 persisted retries](docs/milestone-4.md)
- [Milestone 5 idempotency](docs/milestone-5.md)
- [Milestone 6 durable timers](docs/milestone-6.md)
- [Milestone 7 durable external events](docs/milestone-7.md)
- [Milestone 8 generic execution adapter](docs/milestone-8.md)
- [Milestone 9 Vercel and Cloudflare adapters](docs/milestone-9.md)
- [Milestone 10 typed workflow SDK](docs/milestone-10.md)
- [Milestone 11 history and observability](docs/milestone-11.md)
- [Milestone 12 adversarial correctness](docs/milestone-12.md)
- [Milestone 13 reproducible benchmarks](docs/milestone-13.md)
- [Milestone 14 read-only operations dashboard](docs/milestone-14.md)
- [Milestone 15 durable DAG workflows](docs/milestone-15.md)

## Design summary

PostgreSQL is the sole source of truth. Stateless API, scheduler, recovery, and
executor invocations coordinate through transactions. Work is claimed with
expiring leases; a lease provides temporary ownership for committing a result,
not proof that only one physical invocation ran. The engine therefore provides
at-least-once execution and requires idempotent handling of external effects.
