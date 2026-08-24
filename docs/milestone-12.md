# Milestone 12: adversarial correctness

This phase promotes failure testing from isolated examples to a system-level
correctness gate.

## Complete V1 recovery demonstration

The automated scenario starts a workflow and completes step A. Step B then
loses its executor while RUNNING. Its lease is expired in PostgreSQL, two
recovery invocations race, and exactly one requeues it. A fresh engine instance
claims attempt two and succeeds.

The workflow next persists a one-minute timer and stops running. Two scheduler
invocations race at the due time and exactly one wakes it. Another fresh engine
parks on an approval event. Two identical publishers race; one durable event is
consumed and the duplicate resolves to the same record. A final fresh engine
executes the last step, and the complete history is read back in small cursor
pages without gaps.

The test deliberately reconstructs `DurableEngine` repeatedly. No transition
depends on process memory.

## Enforced and audited invariants

PostgreSQL migration 7 adds an attempt lifecycle constraint: RUNNING attempts
must have no finish time, while every terminal attempt must have one. It also
adds partial indexes for STEP_READY latency lookups and expired-lease metrics.

The cross-table auditor checks properties that a row-local CHECK constraint
cannot express:

- attempt numbers are contiguous and agree with the step's current attempt;
- a RUNNING step has exactly one RUNNING attempt, and other steps have none;
- an activated sequential step has only completed predecessors;
- workflow state agrees with its live or terminal step state;
- completed steps have exactly one completion event;
- every persisted attempt has exactly one claim event;
- an external event can only be consumed by a step in the same workflow.

## Database failure behavior

A separate pool models an invocation losing PostgreSQL connectivity immediately
after claiming work. The durable row remains RUNNING, another pool later
recovers its expired lease, and a replacement engine completes it. Transaction
cleanup now preserves the original operation error even when ROLLBACK fails,
which avoids hiding the actual outage behind a secondary connection error.

Migration execution uses a PostgreSQL advisory lock so two deployment processes
cannot apply the same schema migration concurrently. A lost session releases
that lock automatically.

## Guarantee boundary

Leases fence database commits; they do not prevent a dead or partitioned worker
from having physically executed handler code. The engine therefore guarantees
durable at-least-once execution, not exactly-once execution. External effects
must use `recordEffect`, a provider idempotency key, or equivalent application
deduplication.
