# Architecture

## Scope and principles

The first version supports durable, sequential workflows. DAG scheduling and
arbitrary JavaScript continuation serialization are deliberately excluded from
the core model. A workflow definition is declarative and versioned; an execution
always points to the immutable definition version with which it started.

The design follows these rules:

1. PostgreSQL is the only authoritative state store.
2. Every state transition that affects scheduling is committed atomically with
   its corresponding history event.
3. Dispatch messages are hints containing identifiers, never authoritative state.
4. An executor performs one bounded unit of work and keeps no durable local state.
5. Duplicate physical execution is expected; logical result publication is
   fenced by ownership and database constraints.
6. Time is evaluated by PostgreSQL for lease and scheduling decisions to avoid
   relying on worker clock agreement.

## Overall architecture

```mermaid
flowchart LR
    Client[Client / SDK] -->|start, inspect, signal| API[Workflow API]
    API -->|transactions| PG[(PostgreSQL)]
    Scheduler[Scheduler invocation] -->|promote due retries and timers| PG
    Recovery[Recovery invocation] -->|requeue expired leases| PG
    PG -->|ready task identifiers| Dispatcher[Dispatch coordinator]
    Dispatcher --> Adapter[ExecutionAdapter]
    Adapter --> Local[Local HTTP executor]
    Adapter --> Vercel[Vercel function]
    Adapter --> Cloudflare[Cloudflare Worker]
    Local -->|claim / heartbeat / complete| API
    Vercel -->|claim / heartbeat / complete| API
    Cloudflare -->|claim / heartbeat / complete| API
    API --> PG
    PG --> History[History / metrics readers]
```

An adapter may dispatch a specific step identifier or merely wake an executor.
In either case, the executor must claim current work from PostgreSQL before
running it. Delivery failure is repaired by later scheduler/dispatcher calls;
delivery success does not mean the task was executed.

## Components and responsibilities

| Component | Responsibility | Must not do |
| --- | --- | --- |
| SDK | Define versioned workflows, validate inputs, start and inspect executions, provide stable idempotency keys | Hold authoritative progress or serialize a live JS stack |
| Workflow API | Authenticate, validate requests, perform transactional state changes, expose history | Run long-lived workflow loops |
| Core engine | Define state machines, transition guards, retry calculation, deterministic next-step resolution | Import provider-specific APIs |
| PostgreSQL package | Migrations, repositories, locking/claim queries, constraints | Hide transactions spanning external calls |
| Scheduler | Atomically promote due timers and retries; request dispatch | Sleep until a due time |
| Recovery | Requeue expired leased attempts safely | Assume a dead worker did not perform side effects |
| Dispatch coordinator | Find dispatchable work and call an adapter, tolerating duplicates | Mark a task completed based on delivery |
| Execution adapter | Deliver a small wake-up/task reference to a provider | Carry authoritative workflow state |
| Executor | Claim one task, run one bounded handler, heartbeat if supported, publish result using fencing token | Depend on persistent local disk or memory |
| History/observability | Read append-only events and derive operational metrics | Change workflow state |

## Deployment shape

The API, scheduler, recovery process, and executor may all be separate serverless
functions. They may also run as local processes for development. Correctness is
the same in either topology because all coordination occurs in PostgreSQL.

Scheduler and recovery invocations may overlap and may run more than once. Their
queries are transactional and idempotent. A production deployment invokes them
periodically; exact scheduling is an availability concern, not a correctness
dependency.

## API boundaries

### Public control-plane API

Initial conceptual endpoints:

```text
POST   /v1/workflows/:name/executions
GET    /v1/executions/:executionId
GET    /v1/executions/:executionId/steps
GET    /v1/executions/:executionId/history
POST   /v1/executions/:executionId/events/:eventName
POST   /v1/executions/:executionId/cancel
```

Starting and signaling accept caller-supplied idempotency/deduplication keys.
Responses return persisted resource identifiers and current state, not a promise
that dispatch has occurred.

### Internal executor API

```text
POST /internal/tasks/claim
POST /internal/tasks/:stepId/heartbeat
POST /internal/tasks/:stepId/complete
POST /internal/tasks/:stepId/fail
POST /internal/scheduler/tick
POST /internal/recovery/tick
POST /internal/executions/:executionId/run-next
POST /internal/dispatch/ready
```

Claim returns a `lease_token`, attempt number, definition identity, and step
input. Heartbeat, completion, and failure require both worker identity and the
opaque lease token. Internal endpoints require service authentication.

### Package interfaces

```typescript
export interface ExecutionAdapter {
  dispatch(task: DispatchableTask): Promise<void>;
}

export interface DispatchableTask {
  workflowExecutionId: string;
}
```

The core depends on this interface. Local HTTP, Vercel, and Cloudflare packages
implement it independently.

Conceptual persistence boundaries:

```typescript
interface ExecutionStore {
  startWorkflow(command: StartWorkflow): Promise<WorkflowExecution>;
  claimReadyStep(command: ClaimStep): Promise<ClaimedStep | null>;
  heartbeat(command: HeartbeatStep): Promise<boolean>;
  completeStep(command: CompleteStep): Promise<CompletionResult>;
  failStep(command: FailStep): Promise<FailureResult>;
  promoteDueWork(limit: number): Promise<string[]>;
  recoverExpiredLeases(limit: number): Promise<string[]>;
  publishExternalEvent(command: PublishEvent): Promise<EventResult>;
}
```

Store methods own transaction boundaries. Step handlers never receive a live
database transaction because external work must not keep locks open.

## PostgreSQL schema proposal

The SQL below is a proposal, not an applied migration. UUID generation is shown
conceptually; the implementation may use application-generated UUIDv7 values.

```sql
CREATE TYPE workflow_status AS ENUM
  ('PENDING', 'RUNNING', 'WAITING', 'COMPLETED', 'FAILED', 'CANCELLED');

CREATE TYPE step_status AS ENUM
  ('PENDING', 'READY', 'RUNNING', 'WAITING', 'COMPLETED', 'FAILED', 'RETRY_SCHEDULED');

CREATE TYPE attempt_status AS ENUM
  ('RUNNING', 'SUCCEEDED', 'FAILED', 'ABANDONED');

CREATE TABLE workflow_definitions (
  id uuid PRIMARY KEY,
  name text NOT NULL,
  version integer NOT NULL CHECK (version > 0),
  definition jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (name, version)
);

CREATE TABLE workflow_executions (
  id uuid PRIMARY KEY,
  workflow_definition_id uuid NOT NULL REFERENCES workflow_definitions(id),
  status workflow_status NOT NULL DEFAULT 'PENDING',
  input jsonb NOT NULL,
  output jsonb,
  idempotency_key text,
  request_fingerprint text,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  completed_at timestamptz,
  CHECK ((status IN ('COMPLETED', 'FAILED', 'CANCELLED')) = (completed_at IS NOT NULL)),
  CHECK ((idempotency_key IS NULL) = (request_fingerprint IS NULL))
);

CREATE UNIQUE INDEX workflow_start_idempotency_idx
  ON workflow_executions (workflow_definition_id, idempotency_key)
  WHERE idempotency_key IS NOT NULL;

CREATE TABLE step_executions (
  id uuid PRIMARY KEY,
  workflow_execution_id uuid NOT NULL REFERENCES workflow_executions(id),
  step_name text NOT NULL,
  step_position integer NOT NULL CHECK (step_position >= 0),
  status step_status NOT NULL DEFAULT 'PENDING',
  attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
  input jsonb NOT NULL,
  output jsonb,
  error jsonb,
  idempotency_key text NOT NULL,
  lease_owner text,
  lease_token uuid,
  lease_expires_at timestamptz,
  next_attempt_at timestamptz,
  wake_at timestamptz,
  timer_token uuid,
  waiting_event_name text,
  event_wait_token uuid,
  started_at timestamptz,
  completed_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (workflow_execution_id, step_name),
  UNIQUE (workflow_execution_id, step_position),
  UNIQUE (workflow_execution_id, idempotency_key),
  CHECK (
    (status = 'RUNNING' AND lease_owner IS NOT NULL AND lease_token IS NOT NULL
      AND lease_expires_at IS NOT NULL)
    OR
    (status <> 'RUNNING' AND lease_owner IS NULL AND lease_token IS NULL
      AND lease_expires_at IS NULL)
  ),
  CHECK ((status = 'RETRY_SCHEDULED') = (next_attempt_at IS NOT NULL)),
  CHECK ((status = 'COMPLETED') = (completed_at IS NOT NULL))
);

CREATE TABLE step_attempts (
  id uuid PRIMARY KEY,
  step_execution_id uuid NOT NULL REFERENCES step_executions(id),
  attempt integer NOT NULL CHECK (attempt > 0),
  lease_owner text NOT NULL,
  lease_token uuid NOT NULL UNIQUE,
  status attempt_status NOT NULL,
  error jsonb,
  claimed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  started_at timestamptz,
  finished_at timestamptz,
  UNIQUE (step_execution_id, attempt)
);

CREATE TABLE workflow_events (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  workflow_execution_id uuid NOT NULL REFERENCES workflow_executions(id),
  step_execution_id uuid REFERENCES step_executions(id),
  step_attempt_id uuid REFERENCES step_attempts(id),
  event_type text NOT NULL,
  payload jsonb NOT NULL DEFAULT '{}'::jsonb,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE external_events (
  id uuid PRIMARY KEY,
  workflow_execution_id uuid NOT NULL REFERENCES workflow_executions(id),
  event_name text NOT NULL,
  payload jsonb NOT NULL,
  deduplication_key text NOT NULL,
  request_fingerprint text NOT NULL,
  consumed_by_step_execution_id uuid REFERENCES step_executions(id),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  consumed_at timestamptz,
  UNIQUE (workflow_execution_id, event_name, deduplication_key),
  UNIQUE (consumed_by_step_execution_id)
);

CREATE TABLE step_effects (
  id uuid PRIMARY KEY,
  step_execution_id uuid NOT NULL REFERENCES step_executions(id) ON DELETE CASCADE,
  effect_name text NOT NULL,
  idempotency_key text NOT NULL UNIQUE,
  request_fingerprint text NOT NULL,
  payload jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  UNIQUE (step_execution_id, effect_name)
);

CREATE INDEX step_ready_claim_idx
  ON step_executions (next_attempt_at, created_at)
  WHERE status = 'READY';
CREATE INDEX step_retry_due_idx
  ON step_executions (next_attempt_at)
  WHERE status = 'RETRY_SCHEDULED';
CREATE INDEX step_timer_due_idx
  ON step_executions (wake_at)
  WHERE status = 'WAITING' AND wake_at IS NOT NULL;
CREATE INDEX step_expired_lease_idx
  ON step_executions (lease_expires_at)
  WHERE status = 'RUNNING';
CREATE INDEX step_waiting_event_idx
  ON step_executions (workflow_execution_id, waiting_event_name)
  WHERE status = 'WAITING' AND waiting_event_name IS NOT NULL;
CREATE INDEX workflow_events_execution_idx
  ON workflow_events (workflow_execution_id, id);
CREATE INDEX workflow_status_idx
  ON workflow_executions (status, updated_at);
CREATE INDEX step_effects_step_idx
  ON step_effects (step_execution_id, created_at);
```

`step_attempts` preserves ownership history even after the current lease fields
on `step_executions` are cleared. Error payloads are structured and sanitized;
large blobs should live in object storage and be referenced, not placed directly
in frequently read rows.

## Transactional invariants

- A state transition and its `workflow_events` row commit together.
- At most one current RUNNING lease exists per step row.
- An attempt number is allocated only while holding the step row lock.
- Only the current, unexpired `lease_token` may publish a result or heartbeat.
- Completing a step and making its successor READY happen in one transaction.
- Completing the last step and completing the workflow happen in one transaction.
- External-event insertion and matching consumption happen in one transaction.
- Terminal workflow and step states never transition back to non-terminal states.
