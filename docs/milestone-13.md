# Milestone 13: reproducible benchmarks

The repository now contains parameterized PostgreSQL benchmarks for worker
scaling, workflow volume, injected worker failure, lease recovery, and retry
scheduling.

The standard matrix exercises 1, 10, 50, and 100 logical workers. The full
profile additionally creates and processes 100,000 workflow steps. Failure
profiles cover 0%, 1%, 5%, and 20% deterministic first-attempt worker loss.

Reports contain raw scenario configuration, fixed random seed, OS/CPU/memory,
Node and PostgreSQL versions, important PostgreSQL settings, task throughput,
claim/recovery/scheduler percentiles, connection peaks, database counter deltas,
Docker database CPU samples, and duplicate-execution frequencies.

The runner enforces database isolation: it accepts a database ending in
`_benchmark`, or requires an explicit shared-database reset opt-in. This prevents
an accidental load test against an unrelated database.

See [the benchmark guide](../benchmarks/README.md) for commands and measurement
boundaries. Generated reports are observations, not promises; provider/network
latency and handler execution are intentionally outside this storage-path
microbenchmark.
