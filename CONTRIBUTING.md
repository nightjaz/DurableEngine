# Contributing

Use Node.js 22+, pnpm 11+, and a real PostgreSQL instance for integration tests.
Before opening a change, run `pnpm build`, `pnpm lint`, `pnpm test`, and
`pnpm test:integration` with `DATABASE_URL` set.

Every persisted transition must be documented in a state machine. Every
concurrency-sensitive operation needs a concurrency test. Do not claim
exactly-once external effects, hide correctness work behind TODOs, or introduce
new infrastructure without a measured PostgreSQL limitation.
