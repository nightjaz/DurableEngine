# Milestone 8: generic execution adapter

## Boundary

Dispatch is an availability hint, never ownership. The provider-neutral contract
contains one identifier:

```typescript
interface DispatchableTask {
  workflowExecutionId: string;
}

interface ExecutionAdapter {
  dispatch(task: DispatchableTask): Promise<void>;
}
```

No workflow input, handler code, lease token, attempt count, or mutable state is
placed in the dispatch request. After receiving a hint, an executor must claim
the current READY step from PostgreSQL. The existing lease and fencing checks
remain the only authority for result publication.

## Bounded authenticated executor

The generic receiver is:

```text
POST /internal/executions/:executionId/run-next
Authorization: Bearer <internal-token>
Content-Type: application/json

{}
```

One request claims and runs at most one step. Missing or incorrect credentials
return HTTP 401. Duplicate requests may race, but PostgreSQL row locks allow one
logical claim and fencing prevents duplicate result commits.

The original public `run-next` endpoint remains available as a development and
diagnostic surface. Production dispatch should use the authenticated endpoint.

## HTTP adapter

`@durable-engine/executor-http` posts the identifier to any compatible executor.
It has a bounded timeout, rejects non-2xx responses, and includes only the
internal bearer credential plus an empty JSON body. Provider-specific packages
can implement the same interface later without adding provider imports to core.

The local API server configures this adapter against itself. Starting a workflow
therefore sends an immediate best-effort hint for its first step. Publishing an
external event also dispatches a newly READY successor.

## Lost delivery repair

Immediate dispatch can fail after the database transaction has committed. The
API catches this failure and still returns the persisted workflow. Its step stays
READY.

The stateless repair endpoint is:

```text
POST /internal/dispatch/ready
Authorization: Bearer <internal-token>

{"limit":100}
```

It reads a bounded set of executions with READY steps and invokes the configured
adapter. Its result reports attempted, delivered, and failed hints plus failed
execution IDs. Duplicate scans are safe. `pnpm schedule` and `pnpm recover` also
run this scan when `EXECUTOR_BASE_URL` and `INTERNAL_API_TOKEN` are configured.

No database row is marked dispatched because a successful network response is
not proof of execution. A READY row remains discoverable until an executor
actually claims it.

## Verified behavior

Tests cover:

- Bearer authentication on the internal executor.
- Twenty concurrent duplicate hints to a single-step execution.
- Exactly one handler call and one persisted attempt under that contention.
- Automatic first-step delivery through an adapter.
- Repeated repair scans advancing a three-step workflow one bounded step each.
- Delivery failure reporting while the step remains READY.
- HTTP URL encoding, authorization, minimal request content, and non-2xx errors.
