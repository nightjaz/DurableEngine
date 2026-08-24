export const migrations = [
  {
    version: 1,
    name: "initial_sequential_engine",
    sql: `
      CREATE TYPE workflow_status AS ENUM
        ('PENDING', 'RUNNING', 'WAITING', 'COMPLETED', 'FAILED', 'CANCELLED');

      CREATE TYPE step_status AS ENUM
        ('PENDING', 'READY', 'RUNNING', 'WAITING', 'COMPLETED', 'FAILED', 'RETRY_SCHEDULED');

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
        workflow_execution_id uuid NOT NULL REFERENCES workflow_executions(id) ON DELETE CASCADE,
        step_name text NOT NULL,
        step_position integer NOT NULL CHECK (step_position >= 0),
        status step_status NOT NULL DEFAULT 'PENDING',
        attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
        input jsonb,
        output jsonb,
        error jsonb,
        idempotency_key text NOT NULL,
        started_at timestamptz,
        completed_at timestamptz,
        created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        UNIQUE (workflow_execution_id, step_name),
        UNIQUE (workflow_execution_id, step_position),
        UNIQUE (workflow_execution_id, idempotency_key),
        CHECK ((status = 'COMPLETED') = (completed_at IS NOT NULL)),
        CHECK (status <> 'READY' OR input IS NOT NULL)
      );

      CREATE TABLE workflow_events (
        id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        workflow_execution_id uuid NOT NULL REFERENCES workflow_executions(id) ON DELETE CASCADE,
        step_execution_id uuid REFERENCES step_executions(id) ON DELETE CASCADE,
        event_type text NOT NULL,
        payload jsonb NOT NULL DEFAULT '{}'::jsonb,
        created_at timestamptz NOT NULL DEFAULT clock_timestamp()
      );

      CREATE INDEX step_execution_order_idx
        ON step_executions (workflow_execution_id, step_position);
      CREATE INDEX step_ready_idx
        ON step_executions (workflow_execution_id, step_position)
        WHERE status = 'READY';
      CREATE INDEX workflow_events_execution_idx
        ON workflow_events (workflow_execution_id, id);
      CREATE INDEX workflow_execution_status_idx
        ON workflow_executions (status, updated_at);
    `
  },
  {
    version: 2,
    name: "leased_step_claiming",
    sql: `
      CREATE TYPE attempt_status AS ENUM
        ('RUNNING', 'SUCCEEDED', 'FAILED', 'ABANDONED');

      ALTER TABLE step_executions
        ADD COLUMN lease_owner text,
        ADD COLUMN lease_token uuid,
        ADD COLUMN lease_expires_at timestamptz;

      ALTER TABLE step_executions
        ADD CONSTRAINT step_running_requires_lease CHECK (
          (status = 'RUNNING' AND lease_owner IS NOT NULL AND lease_token IS NOT NULL
            AND lease_expires_at IS NOT NULL)
          OR
          (status <> 'RUNNING' AND lease_owner IS NULL AND lease_token IS NULL
            AND lease_expires_at IS NULL)
        );

      CREATE TABLE step_attempts (
        id uuid PRIMARY KEY,
        step_execution_id uuid NOT NULL REFERENCES step_executions(id) ON DELETE CASCADE,
        attempt integer NOT NULL CHECK (attempt > 0),
        lease_owner text NOT NULL,
        lease_token uuid NOT NULL UNIQUE,
        status attempt_status NOT NULL,
        error jsonb,
        claimed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        finished_at timestamptz,
        UNIQUE (step_execution_id, attempt)
      );

      CREATE INDEX step_ready_claim_idx
        ON step_executions (created_at, id)
        WHERE status = 'READY';
      CREATE INDEX step_expired_lease_idx
        ON step_executions (lease_expires_at)
        WHERE status = 'RUNNING';
      CREATE INDEX step_attempt_history_idx
        ON step_attempts (step_execution_id, attempt);
    `
  },
  {
    version: 3,
    name: "persisted_retry_policies",
    sql: `
      CREATE TABLE workflow_step_policies (
        workflow_definition_id uuid NOT NULL REFERENCES workflow_definitions(id) ON DELETE CASCADE,
        step_name text NOT NULL,
        max_attempts integer NOT NULL CHECK (max_attempts BETWEEN 1 AND 100),
        initial_delay_ms integer NOT NULL CHECK (initial_delay_ms >= 0),
        multiplier double precision NOT NULL CHECK (multiplier >= 1),
        max_delay_ms integer NOT NULL CHECK (max_delay_ms >= initial_delay_ms),
        retryable_error_names text[] NOT NULL DEFAULT '{}',
        PRIMARY KEY (workflow_definition_id, step_name)
      );

      ALTER TABLE step_executions
        ADD COLUMN max_attempts integer NOT NULL DEFAULT 1 CHECK (max_attempts BETWEEN 1 AND 100),
        ADD COLUMN initial_retry_delay_ms integer NOT NULL DEFAULT 0 CHECK (initial_retry_delay_ms >= 0),
        ADD COLUMN retry_multiplier double precision NOT NULL DEFAULT 1 CHECK (retry_multiplier >= 1),
        ADD COLUMN max_retry_delay_ms integer NOT NULL DEFAULT 0
          CHECK (max_retry_delay_ms >= initial_retry_delay_ms),
        ADD COLUMN retryable_error_names text[] NOT NULL DEFAULT '{}',
        ADD COLUMN next_attempt_at timestamptz;

      ALTER TABLE step_executions
        ADD CONSTRAINT retry_schedule_requires_timestamp CHECK (
          (status = 'RETRY_SCHEDULED' AND next_attempt_at IS NOT NULL)
          OR (status <> 'RETRY_SCHEDULED' AND next_attempt_at IS NULL)
        );

      CREATE INDEX step_retry_due_idx
        ON step_executions (next_attempt_at, id)
        WHERE status = 'RETRY_SCHEDULED';
    `
  },
  {
    version: 4,
    name: "idempotent_step_effects",
    sql: `
      ALTER TABLE workflow_executions
        ADD CONSTRAINT workflow_idempotency_key_length CHECK (
          idempotency_key IS NULL OR length(idempotency_key) BETWEEN 1 AND 256
        );

      CREATE TABLE step_effects (
        id uuid PRIMARY KEY,
        step_execution_id uuid NOT NULL REFERENCES step_executions(id) ON DELETE CASCADE,
        effect_name text NOT NULL CHECK (length(effect_name) BETWEEN 1 AND 128),
        idempotency_key text NOT NULL,
        request_fingerprint text NOT NULL,
        payload jsonb NOT NULL,
        created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        UNIQUE (step_execution_id, effect_name),
        UNIQUE (idempotency_key)
      );

      CREATE INDEX step_effects_step_idx
        ON step_effects (step_execution_id, created_at);
    `
  },
  {
    version: 5,
    name: "durable_step_timers",
    sql: `
      ALTER TABLE step_executions
        ADD COLUMN wake_at timestamptz,
        ADD COLUMN timer_token uuid;

      ALTER TABLE step_executions
        ADD CONSTRAINT waiting_step_requires_timer CHECK (
          (status = 'WAITING' AND wake_at IS NOT NULL AND timer_token IS NOT NULL)
          OR (status <> 'WAITING' AND wake_at IS NULL AND timer_token IS NULL)
        );

      CREATE UNIQUE INDEX step_timer_token_idx
        ON step_executions (timer_token)
        WHERE timer_token IS NOT NULL;
      CREATE INDEX step_timer_due_idx
        ON step_executions (wake_at, id)
        WHERE status = 'WAITING';
    `
  },
  {
    version: 6,
    name: "durable_external_events",
    sql: `
      ALTER TABLE step_executions
        DROP CONSTRAINT waiting_step_requires_timer,
        ADD COLUMN waiting_event_name text,
        ADD COLUMN event_wait_token uuid;

      ALTER TABLE step_executions
        ADD CONSTRAINT waiting_step_requires_one_wait_source CHECK (
          (
            status = 'WAITING' AND
            (
              (wake_at IS NOT NULL AND timer_token IS NOT NULL
                AND waiting_event_name IS NULL AND event_wait_token IS NULL)
              OR
              (wake_at IS NULL AND timer_token IS NULL
                AND waiting_event_name IS NOT NULL AND event_wait_token IS NOT NULL)
            )
          )
          OR
          (
            status <> 'WAITING' AND wake_at IS NULL AND timer_token IS NULL
              AND waiting_event_name IS NULL AND event_wait_token IS NULL
          )
        );

      CREATE UNIQUE INDEX step_event_wait_token_idx
        ON step_executions (event_wait_token)
        WHERE event_wait_token IS NOT NULL;
      CREATE INDEX step_waiting_event_idx
        ON step_executions (workflow_execution_id, waiting_event_name)
        WHERE status = 'WAITING' AND waiting_event_name IS NOT NULL;

      CREATE TABLE external_events (
        id uuid PRIMARY KEY,
        workflow_execution_id uuid NOT NULL REFERENCES workflow_executions(id) ON DELETE CASCADE,
        event_name text NOT NULL CHECK (length(event_name) BETWEEN 1 AND 128),
        payload jsonb NOT NULL,
        deduplication_key text NOT NULL CHECK (length(deduplication_key) BETWEEN 1 AND 256),
        request_fingerprint text NOT NULL,
        consumed_by_step_execution_id uuid REFERENCES step_executions(id) ON DELETE SET NULL,
        created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        consumed_at timestamptz,
        UNIQUE (workflow_execution_id, event_name, deduplication_key),
        UNIQUE (consumed_by_step_execution_id),
        CHECK ((consumed_by_step_execution_id IS NULL) = (consumed_at IS NULL))
      );

      CREATE INDEX external_events_unconsumed_idx
        ON external_events (workflow_execution_id, event_name, created_at, id)
        WHERE consumed_by_step_execution_id IS NULL;
    `
  },
  {
    version: 7,
    name: "correctness_invariants_and_observability_indexes",
    sql: `
      ALTER TABLE step_attempts
        ADD CONSTRAINT step_attempt_finished_state CHECK (
          (status = 'RUNNING' AND finished_at IS NULL)
          OR (status <> 'RUNNING' AND finished_at IS NOT NULL)
        );

      CREATE INDEX workflow_step_ready_history_idx
        ON workflow_events (step_execution_id, id DESC)
        WHERE event_type = 'STEP_READY';

      CREATE INDEX workflow_expired_lease_event_idx
        ON workflow_events (id)
        WHERE event_type = 'STEP_LEASE_EXPIRED';
    `
  },
  {
    version: 8,
    name: "dag_step_dependencies",
    sql: `
      ALTER TABLE step_executions
        ADD CONSTRAINT step_execution_workflow_identity UNIQUE (workflow_execution_id, id);

      CREATE TABLE step_execution_dependencies (
        workflow_execution_id uuid NOT NULL REFERENCES workflow_executions(id) ON DELETE CASCADE,
        step_execution_id uuid NOT NULL,
        predecessor_step_execution_id uuid NOT NULL,
        predecessor_step_name text NOT NULL CHECK (length(predecessor_step_name) BETWEEN 1 AND 128),
        dependency_order integer NOT NULL CHECK (dependency_order >= 0),
        PRIMARY KEY (step_execution_id, predecessor_step_execution_id),
        UNIQUE (step_execution_id, dependency_order),
        CHECK (step_execution_id <> predecessor_step_execution_id),
        FOREIGN KEY (workflow_execution_id, step_execution_id)
          REFERENCES step_executions(workflow_execution_id, id) ON DELETE CASCADE,
        FOREIGN KEY (workflow_execution_id, predecessor_step_execution_id)
          REFERENCES step_executions(workflow_execution_id, id) ON DELETE CASCADE
      );

      INSERT INTO step_execution_dependencies
        (workflow_execution_id, step_execution_id, predecessor_step_execution_id,
         predecessor_step_name, dependency_order)
      SELECT current.workflow_execution_id, current.id, previous.id, previous.step_name, 0
      FROM step_executions current
      JOIN step_executions previous
        ON previous.workflow_execution_id = current.workflow_execution_id
       AND previous.step_position = current.step_position - 1;

      CREATE INDEX step_dependency_predecessor_idx
        ON step_execution_dependencies (predecessor_step_execution_id, step_execution_id);
    `
  }
] as const;
