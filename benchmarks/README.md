# Reproducible benchmarks

The benchmark runner measures the PostgreSQL execution path with real workflow,
step, attempt, history, lease-recovery, and retry-scheduler rows. Setup time is
reported separately and excluded from task throughput.

## Profiles

| Profile | Purpose | Scale |
| --- | --- | --- |
| `smoke` | Instrumentation and CI validation | 100 tasks, 1/10 workers, 0%/5% failures |
| `standard` | Normal local comparison | 1,000-task 1/10/50/100-worker matrix, 10,000-workflow volume case, all failure rates |
| `full` | Requested maximum scale | Adds 100,000 workflow steps and 10,000-task failure/scheduler cases |

Run against a dedicated database whose name ends in `_benchmark`:

```powershell
$env:DATABASE_URL = "postgres://durable:durable@localhost:5432/durable_engine_benchmark"
pnpm bench:smoke -- --output benchmarks/results/smoke.json
pnpm bench -- --output benchmarks/results/standard.json
pnpm bench:full -- --output benchmarks/results/full.json
```

For the existing local development database, the destructive reset must be
explicit:

```powershell
$env:BENCHMARK_ALLOW_SHARED_DATABASE_RESET = "1"
```

The runner refuses otherwise. Every scenario truncates workflow data to prevent
earlier executions from affecting task selection; migration history and schema
remain intact.

## Measurements

- Task throughput is completed one-step workflows divided by measured claim and
  commit wall time. Workflow creation is setup and reported separately.
- Claim, recovery, and scheduler latency use monotonic-clock samples and
  nearest-rank p50/p95/p99 calculations.
- Failure populations are exact and deterministic for a recorded seed. A 5%
  run over 1,000 tasks injects exactly 50 first-attempt worker losses.
- Duplicate frequency counts step IDs claimed more than once. Expected injected
  recovery is separated from unexpected duplicates.
- PostgreSQL counters are flushed on every pooled connection before snapshots;
  deltas include the small, visible measurement-harness overhead.
- Connection metrics report peak active and open connections in the benchmark
  pool. The runner caps the pool at 90 connections, reserving capacity under the
  Compose database's default 100-connection limit; 100 logical workers therefore
  contend through at most 90 database connections.
- Database CPU is sampled from the Compose PostgreSQL container with
  `docker stats`. It is marked unavailable when Docker or the container cannot
  be found. Very short smoke scenarios may produce only one CPU sample and are
  not suitable for CPU comparisons.

## Interpretation limits

These are storage-engine microbenchmarks, not hosted-provider claims. They omit
HTTP/network latency and application handler work. Docker Desktop resource
limits, PostgreSQL configuration, background processes, storage, and thermal
state all affect results. Compare repeated runs on the same controlled machine;
do not treat one laptop run as a universal capacity number.

No benchmark has a hard pass/fail throughput threshold. Correctness remains in
the adversarial test suite, while these scripts expose performance regressions
through comparable JSON reports.
