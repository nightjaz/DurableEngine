# Milestone 15: durable DAG workflows

The engine now supports explicit directed acyclic graphs while preserving every
legacy sequential definition. A sequential workflow omits `dependsOn` on every
step. A DAG declares it on every step, including `dependsOn: []` on roots.

## Graph contract

- Definitions reject mixed implicit/explicit modes, missing nodes, duplicate
  edges, self-edges, and cycles before registration.
- A root receives the workflow input.
- A step with one predecessor receives that predecessor's output directly.
- Fan-in receives an object keyed by predecessor name in declared dependency
  order. For example, `dependsOn: ["ocr", "metadata"]` receives
  `{ "ocr": ..., "metadata": ... }`.
- One terminal step becomes the workflow output directly. Multiple terminals
  produce an object keyed by terminal step name in definition order. An output
  schema therefore requires exactly one terminal step.

## Durable scheduling

Migration 8 adds `step_execution_dependencies` with same-workflow foreign keys,
edge uniqueness, and deterministic dependency ordering. Execution start
materializes every edge and makes all roots READY in one transaction.

When a predecessor commits, the workflow row lock serializes dependency
resolution. A successor changes from PENDING to READY only when every persisted
predecessor is COMPLETED. The conditional update and transaction make the
release exactly once even when branches finish concurrently. Dispatch scans now
return one hint per READY step, so multiple branches from one execution can run
on independent workers.

Timers and event waits are graph-aware: the workflow stays RUNNING while another
branch is runnable and becomes WAITING only when all unfinished work is waiting.
Timer wake-up also operates while sibling branches are active.

## SDK and operations

The untyped SDK exports `dagStep`. The typed SDK exports `dependsOn` and
`defineDagWorkflow`; dependency lists participate in the immutable definition
fingerprint. Step inspection and the operations dashboard expose predecessor
names.

## Verification

The test suite covers graph rejection, parallel fan-out, deterministic fan-in,
engine reconstruction between graph levels, multiple roots and terminals,
duplicate dispatch hints, branch failure isolation, and dependency-aware global
invariants. Legacy sequential, retry, timer, event, recovery, adapter, dashboard,
and observability tests remain green.
