# Milestone 1: durable sequential execution

## Runtime model

The API registers the example's immutable definition on startup. Handlers remain
application code; their stable names and order are persisted as definition JSON.
Each `run-next` request executes at most one handler and returns. No process-local
cursor determines what happens next.

## Exact database progression

Starting an A -> B -> C execution is one transaction:

1. Insert `workflow_executions` as `PENDING`.
2. Append `WORKFLOW_STARTED`.
3. Materialize A as `READY`, and B/C as `PENDING`.
4. Store the workflow input on A and stable idempotency keys on every step.
5. Append `STEP_READY` for A.
6. Change the workflow to `RUNNING` and commit.

Running A uses two short transactions around the external handler:

1. Lock the first READY step, change A to `RUNNING`, increment its attempt, create
   a leased attempt, and append `STEP_CLAIMED`; commit.
2. Run A without holding a database transaction.
3. Lock the workflow and A, store A's output, and change A to `COMPLETED`.
4. Copy A's output into B's input and change B from `PENDING` to `READY`.
5. Append `STEP_COMPLETED` and `STEP_READY`; commit together.

The API may now stop indefinitely. On restart, the definition is checked against
the immutable persisted version. The next request sees A as `COMPLETED` and can
claim only B. The same transition advances B to C.

Completing C stores its output, changes C to `COMPLETED`, and changes the workflow
to `COMPLETED` with the final output and completion timestamp in the same
transaction. `WORKFLOW_COMPLETED` is appended before that transaction commits.

If a handler throws, its step and workflow become `FAILED` and corresponding
events commit together. Milestone 1 intentionally has no automatic retry.

## Milestone boundary

The original milestone recovers from process restarts between committed steps.
Milestone 2 now adds expiring leases, durable attempt history, and safe requeueing
for a process crash while a step is `RUNNING`.
