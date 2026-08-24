import { createHash, randomUUID } from "node:crypto";
import type {
  ClaimedStep,
  ClaimStepCommand,
  ExecutionStore,
  ExternalEventRecord,
  ExecutionListOptions,
  ExecutorActivityRecord,
  IdempotentEffectRecord,
  JsonValue,
  ObservabilitySnapshot,
  DurationMetricSummary,
  RetryPolicy,
  PublishEventCommand,
  StartExecutionCommand,
  StepExecutionRecord,
  WorkflowDefinition,
  WorkflowDefinitionSummary,
  WorkflowHistoryPage,
  WorkflowExecutionRecord
} from "@durable-engine/core";
import { ConflictError, NotFoundError } from "@durable-engine/core";
import type { Pool, PoolClient } from "pg";

type Row = Record<string, any>;

export interface PostgresStoreOptions {
  /** Retry/scheduler fake clock for deterministic tests. Leases always use database time. */
  retryClock?: () => Date;
  /** Timer fake clock for deterministic tests. Production defaults to PostgreSQL time. */
  timerClock?: () => Date;
}

export class PostgresExecutionStore implements ExecutionStore {
  constructor(
    private readonly pool: Pool,
    private readonly options: PostgresStoreOptions = {}
  ) {}

  async registerDefinition(definition: WorkflowDefinition): Promise<void> {
    const isDag = definition.steps.every((step) => step.dependsOn !== undefined);
    const persisted = definition.definitionFingerprint === undefined && !isDag
      ? { type: "sequential", steps: definition.steps.map((step) => step.name) }
      : {
          type: isDag ? "dag" : "sequential",
          ...(definition.definitionFingerprint === undefined ? {} : { fingerprint: definition.definitionFingerprint }),
          inputSchema: definition.inputSchema?.id ?? null,
          outputSchema: definition.outputSchema?.id ?? null,
          steps: definition.steps.map((step) => ({
            name: step.name,
            definition: step.definition ?? null,
            ...(isDag ? { dependsOn: [...(step.dependsOn ?? [])] } : {})
          }))
        };
    await this.transaction(async (client) => {
      await client.query(
        `INSERT INTO workflow_definitions (id, name, version, definition)
         VALUES ($1, $2, $3, $4::jsonb)
         ON CONFLICT (name, version) DO NOTHING`,
        [randomUUID(), definition.name, definition.version, JSON.stringify(persisted)]
      );
      const result = await client.query(
        "SELECT definition FROM workflow_definitions WHERE name = $1 AND version = $2",
        [definition.name, definition.version]
      );
      const current = result.rows[0]?.definition;
      if (this.canonicalJson(current) !== this.canonicalJson(persisted)) {
        throw new ConflictError(
          `Workflow ${definition.name}@${definition.version} already exists with a different definition`
        );
      }
      const definitionIdResult = await client.query(
        "SELECT id FROM workflow_definitions WHERE name = $1 AND version = $2",
        [definition.name, definition.version]
      );
      const definitionId = definitionIdResult.rows[0]?.id;
      if (!definitionId) throw new Error("Registered workflow definition disappeared");
      for (const step of definition.steps) {
        const policy = this.normalizeRetryPolicy(step.retryPolicy);
        await client.query(
          `INSERT INTO workflow_step_policies
             (workflow_definition_id, step_name, max_attempts, initial_delay_ms,
              multiplier, max_delay_ms, retryable_error_names)
           VALUES ($1, $2, $3, $4, $5, $6, $7)
           ON CONFLICT (workflow_definition_id, step_name) DO NOTHING`,
          [
            definitionId,
            step.name,
            policy.maxAttempts,
            policy.initialDelayMs,
            policy.multiplier,
            policy.maxDelayMs,
            [...(policy.retryableErrorNames ?? [])]
          ]
        );
        const stored = await client.query(
          `SELECT * FROM workflow_step_policies
           WHERE workflow_definition_id = $1 AND step_name = $2`,
          [definitionId, step.name]
        );
        const row = stored.rows[0];
        const storedPolicy = {
          maxAttempts: row.max_attempts,
          initialDelayMs: row.initial_delay_ms,
          multiplier: row.multiplier,
          maxDelayMs: row.max_delay_ms,
          retryableErrorNames: row.retryable_error_names
        };
        if (this.canonicalJson(storedPolicy) !== this.canonicalJson({
          ...policy,
          retryableErrorNames: [...(policy.retryableErrorNames ?? [])]
        })) {
          throw new ConflictError(
            `Workflow ${definition.name}@${definition.version}/${step.name} already has a different retry policy`
          );
        }
      }
    });
  }

  async startExecution(command: StartExecutionCommand): Promise<WorkflowExecutionRecord> {
    if (command.idempotencyKey !== undefined && (command.idempotencyKey.length < 1 || command.idempotencyKey.length > 256)) {
      throw new Error("idempotencyKey must contain between 1 and 256 characters");
    }
    return this.transaction(async (client) => {
      const definitionResult = command.version === undefined
        ? await client.query(
            `SELECT * FROM workflow_definitions
             WHERE name = $1 ORDER BY version DESC LIMIT 1`,
            [command.workflowName]
          )
        : await client.query(
            "SELECT * FROM workflow_definitions WHERE name = $1 AND version = $2",
            [command.workflowName, command.version]
          );
      const definition = definitionResult.rows[0];
      if (!definition) {
        throw new NotFoundError(
          command.version === undefined
            ? `Workflow ${command.workflowName} does not exist`
            : `Workflow ${command.workflowName}@${command.version} does not exist`
        );
      }

      const fingerprint = command.idempotencyKey
        ? this.fingerprint({ definitionId: definition.id, input: command.input })
        : null;
      const executionId = randomUUID();
      const inserted = await client.query(
        `INSERT INTO workflow_executions
           (id, workflow_definition_id, status, input, idempotency_key, request_fingerprint)
         VALUES ($1, $2, 'PENDING', $3::jsonb, $4, $5)
         ON CONFLICT (workflow_definition_id, idempotency_key)
           WHERE idempotency_key IS NOT NULL
         DO NOTHING
         RETURNING id`,
        [executionId, definition.id, JSON.stringify(command.input), command.idempotencyKey ?? null, fingerprint]
      );

      if (inserted.rowCount === 0) {
        const existing = await client.query(
          `SELECT we.*, wd.name AS definition_name, wd.version AS definition_version
           FROM workflow_executions we
           JOIN workflow_definitions wd ON wd.id = we.workflow_definition_id
           WHERE we.workflow_definition_id = $1 AND we.idempotency_key = $2`,
          [definition.id, command.idempotencyKey]
        );
        const row = existing.rows[0];
        if (!row) throw new Error("Idempotent execution disappeared during start");
        if (row.request_fingerprint !== fingerprint) {
          throw new ConflictError("Idempotency key was already used with different workflow input");
        }
        return this.mapExecution(row);
      }

      const persistedSteps = definition.definition.steps as Array<string | { name: string; dependsOn?: string[] }>;
      const stepNames = persistedSteps.map((step) => typeof step === "string" ? step : step.name);
      const isDag = definition.definition.type === "dag";
      const policyResult = await client.query(
        "SELECT * FROM workflow_step_policies WHERE workflow_definition_id = $1",
        [definition.id]
      );
      const policies = new Map(policyResult.rows.map((row) => [row.step_name, row]));
      await this.appendEvent(client, executionId, null, "WORKFLOW_STARTED", {
        definitionName: definition.name,
        definitionVersion: definition.version
      });
      const stepIds = new Map(stepNames.map((name) => [name, randomUUID()]));
      for (let position = 0; position < stepNames.length; position += 1) {
        const name = stepNames[position];
        if (!name) throw new Error("Persisted workflow contains an invalid step name");
        const stepId = stepIds.get(name)!;
        const descriptor = persistedSteps[position]!;
        const dependencies = isDag && typeof descriptor !== "string"
          ? descriptor.dependsOn ?? []
          : position === 0 ? [] : [stepNames[position - 1]!];
        const status = dependencies.length === 0 ? "READY" : "PENDING";
        const input = dependencies.length === 0 ? JSON.stringify(command.input) : null;
        const policy = policies.get(name);
        if (!policy) throw new Error(`Persisted workflow step ${name} has no retry policy`);
        await client.query(
          `INSERT INTO step_executions
             (id, workflow_execution_id, step_name, step_position, status, input, idempotency_key,
              max_attempts, initial_retry_delay_ms, retry_multiplier,
              max_retry_delay_ms, retryable_error_names)
           VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7, $8, $9, $10, $11, $12)`,
          [
            stepId,
            executionId,
            name,
            position,
            status,
            input,
            `${executionId}:${name}`,
            policy.max_attempts,
            policy.initial_delay_ms,
            policy.multiplier,
            policy.max_delay_ms,
            policy.retryable_error_names
          ]
        );
        if (status === "READY") {
          await this.appendEvent(client, executionId, stepId, "STEP_READY", { stepName: name });
        }
      }
      for (let position = 0; position < stepNames.length; position += 1) {
        const name = stepNames[position]!;
        const descriptor = persistedSteps[position]!;
        const dependencies = isDag && typeof descriptor !== "string"
          ? descriptor.dependsOn ?? []
          : position === 0 ? [] : [stepNames[position - 1]!];
        for (let dependencyOrder = 0; dependencyOrder < dependencies.length; dependencyOrder += 1) {
          const predecessorName = dependencies[dependencyOrder]!;
          const predecessorId = stepIds.get(predecessorName);
          if (!predecessorId) throw new Error(`Persisted workflow dependency ${predecessorName} does not exist`);
          await client.query(
            `INSERT INTO step_execution_dependencies
               (workflow_execution_id, step_execution_id, predecessor_step_execution_id,
                predecessor_step_name, dependency_order)
             VALUES ($1, $2, $3, $4, $5)`,
            [executionId, stepIds.get(name), predecessorId, predecessorName, dependencyOrder]
          );
        }
      }
      await client.query(
        "UPDATE workflow_executions SET status = 'RUNNING', updated_at = clock_timestamp() WHERE id = $1",
        [executionId]
      );
      return this.requireExecution(client, executionId);
    });
  }

  async getExecution(id: string): Promise<WorkflowExecutionRecord | null> {
    const result = await this.pool.query(
      `SELECT we.*, wd.name AS definition_name, wd.version AS definition_version
       FROM workflow_executions we
       JOIN workflow_definitions wd ON wd.id = we.workflow_definition_id
       WHERE we.id = $1`,
      [id]
    );
    return result.rows[0] ? this.mapExecution(result.rows[0]) : null;
  }

  async listSteps(executionId: string): Promise<StepExecutionRecord[]> {
    const result = await this.pool.query(
      `SELECT se.*,
              COALESCE((
                SELECT array_agg(d.predecessor_step_name ORDER BY d.dependency_order)
                FROM step_execution_dependencies d WHERE d.step_execution_id = se.id
              ), ARRAY[]::text[]) AS dependencies
       FROM step_executions se WHERE workflow_execution_id = $1 ORDER BY step_position`,
      [executionId]
    );
    return result.rows.map((row) => this.mapStep(row));
  }

  async listWorkflowEvents(
    executionId: string,
    afterId: string | null,
    limit: number
  ): Promise<WorkflowHistoryPage> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 200) {
      throw new Error("limit must be an integer between 1 and 200");
    }
    if (afterId !== null && !/^\d+$/.test(afterId)) {
      throw new Error("afterId must be a non-negative event id");
    }
    const execution = await this.pool.query(
      "SELECT 1 FROM workflow_executions WHERE id = $1",
      [executionId]
    );
    if (execution.rowCount !== 1) throw new NotFoundError(`Execution ${executionId} does not exist`);
    const result = await this.pool.query(
      `SELECT * FROM workflow_events
       WHERE workflow_execution_id = $1 AND id > COALESCE($2::bigint, 0)
       ORDER BY id
       LIMIT $3`,
      [executionId, afterId, limit + 1]
    );
    const hasMore = result.rows.length > limit;
    const rows = result.rows.slice(0, limit);
    return {
      events: rows.map((row) => ({
        id: String(row.id),
        workflowExecutionId: row.workflow_execution_id,
        stepExecutionId: row.step_execution_id,
        eventType: row.event_type,
        payload: this.redactHistoryPayload(row.payload) as JsonValue,
        createdAt: row.created_at
      })),
      nextCursor: hasMore && rows.length > 0 ? String(rows.at(-1)?.id) : null
    };
  }

  async getObservabilitySnapshot(): Promise<ObservabilitySnapshot> {
    return this.transaction(async (client) => {
      await client.query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY");
      const clock = await client.query("SELECT clock_timestamp() AS collected_at");
      const workflows = await client.query(
        "SELECT status, count(*)::integer AS count FROM workflow_executions GROUP BY status"
      );
      const steps = await client.query(
        "SELECT status, count(*)::integer AS count FROM step_executions GROUP BY status"
      );
      const attempts = await client.query(
            `SELECT count(*)::integer AS total,
                    count(*) FILTER (WHERE attempt > 1)::integer AS retries,
                    count(*) FILTER (WHERE status = 'FAILED')::integer AS failures,
                    count(*) FILTER (WHERE status = 'ABANDONED')::integer AS abandoned
             FROM step_attempts`
      );
      const expiredLeases = await client.query(
        "SELECT count(*)::integer AS count FROM workflow_events WHERE event_type = 'STEP_LEASE_EXPIRED'"
      );
      const executionDuration = await client.query(
            `SELECT count(*)::integer AS count, min(value_ms) AS minimum_ms,
                    avg(value_ms) AS average_ms,
                    percentile_cont(0.50) WITHIN GROUP (ORDER BY value_ms) AS p50_ms,
                    percentile_cont(0.95) WITHIN GROUP (ORDER BY value_ms) AS p95_ms,
                    percentile_cont(0.99) WITHIN GROUP (ORDER BY value_ms) AS p99_ms,
                    max(value_ms) AS maximum_ms
             FROM (
               SELECT extract(epoch FROM (completed_at - created_at)) * 1000 AS value_ms
               FROM workflow_executions WHERE completed_at IS NOT NULL
             ) values_ms`
      );
      const queueDuration = await client.query(
            `SELECT count(*)::integer AS count, min(value_ms) AS minimum_ms,
                    avg(value_ms) AS average_ms,
                    percentile_cont(0.50) WITHIN GROUP (ORDER BY value_ms) AS p50_ms,
                    percentile_cont(0.95) WITHIN GROUP (ORDER BY value_ms) AS p95_ms,
                    percentile_cont(0.99) WITHIN GROUP (ORDER BY value_ms) AS p99_ms,
                    max(value_ms) AS maximum_ms
             FROM (
               SELECT extract(epoch FROM (sa.claimed_at - ready.created_at)) * 1000 AS value_ms
               FROM step_attempts sa
               JOIN step_executions se ON se.id = sa.step_execution_id
               JOIN LATERAL (
                 SELECT created_at FROM workflow_events we
                 WHERE we.step_execution_id = se.id AND we.event_type = 'STEP_READY'
                   AND we.created_at <= sa.claimed_at
                 ORDER BY we.id DESC LIMIT 1
               ) ready ON true
             ) values_ms`
      );
      const attemptDuration = await client.query(
            `SELECT count(*)::integer AS count, min(value_ms) AS minimum_ms,
                    avg(value_ms) AS average_ms,
                    percentile_cont(0.50) WITHIN GROUP (ORDER BY value_ms) AS p50_ms,
                    percentile_cont(0.95) WITHIN GROUP (ORDER BY value_ms) AS p95_ms,
                    percentile_cont(0.99) WITHIN GROUP (ORDER BY value_ms) AS p99_ms,
                    max(value_ms) AS maximum_ms
             FROM (
               SELECT extract(epoch FROM (finished_at - claimed_at)) * 1000 AS value_ms
               FROM step_attempts WHERE finished_at IS NOT NULL
             ) values_ms`
      );
      const workflowByStatus = this.statusCounts(
        ["PENDING", "RUNNING", "WAITING", "COMPLETED", "FAILED", "CANCELLED"],
        workflows.rows
      );
      const stepByStatus = this.statusCounts(
        ["PENDING", "READY", "RUNNING", "WAITING", "COMPLETED", "FAILED", "RETRY_SCHEDULED"],
        steps.rows
      );
      const attempt = attempts.rows[0];
      return {
        collectedAt: clock.rows[0].collected_at,
        workflows: {
          active: workflowByStatus.PENDING + workflowByStatus.RUNNING,
          waiting: workflowByStatus.WAITING,
          completed: workflowByStatus.COMPLETED,
          failed: workflowByStatus.FAILED,
          byStatus: workflowByStatus
        },
        steps: {
          ready: stepByStatus.READY,
          running: stepByStatus.RUNNING,
          waiting: stepByStatus.WAITING,
          retryScheduled: stepByStatus.RETRY_SCHEDULED,
          failed: stepByStatus.FAILED,
          byStatus: stepByStatus
        },
        attempts: {
          total: attempt.total,
          retries: attempt.retries,
          failures: attempt.failures,
          abandoned: attempt.abandoned,
          expiredLeases: expiredLeases.rows[0].count
        },
        durations: {
          execution: this.mapDurationMetric(executionDuration.rows[0]),
          queue: this.mapDurationMetric(queueDuration.rows[0]),
          attempt: this.mapDurationMetric(attemptDuration.rows[0])
        }
      };
    });
  }

  async listWorkflowDefinitions(limit: number): Promise<WorkflowDefinitionSummary[]> {
    const result = await this.pool.query(
      `SELECT wd.id, wd.name, wd.version, wd.created_at,
              jsonb_array_length(wd.definition->'steps')::integer AS step_count,
              count(we.id)::integer AS execution_count,
              count(we.id) FILTER (WHERE we.status IN ('PENDING', 'RUNNING', 'WAITING'))::integer
                AS active_execution_count,
              count(we.id) FILTER (WHERE we.status = 'FAILED')::integer AS failed_execution_count,
              max(we.created_at) AS last_execution_at
       FROM workflow_definitions wd
       LEFT JOIN workflow_executions we ON we.workflow_definition_id = wd.id
       GROUP BY wd.id
       ORDER BY wd.name, wd.version DESC
       LIMIT $1`,
      [limit]
    );
    return result.rows.map((row) => ({
      id: row.id,
      name: row.name,
      version: row.version,
      stepCount: row.step_count,
      executionCount: row.execution_count,
      activeExecutionCount: row.active_execution_count,
      failedExecutionCount: row.failed_execution_count,
      createdAt: row.created_at,
      lastExecutionAt: row.last_execution_at
    }));
  }

  async listExecutions(options: ExecutionListOptions): Promise<WorkflowExecutionRecord[]> {
    const result = await this.pool.query(
      `SELECT we.*, wd.name AS definition_name, wd.version AS definition_version
       FROM workflow_executions we
       JOIN workflow_definitions wd ON wd.id = we.workflow_definition_id
       WHERE ($1::workflow_status IS NULL OR we.status = $1::workflow_status)
         AND ($2::text IS NULL OR wd.name = $2::text)
       ORDER BY we.created_at DESC, we.id DESC
       LIMIT $3`,
      [options.status ?? null, options.workflowName ?? null, options.limit]
    );
    return result.rows.map((row) => this.mapExecution(row));
  }

  async listExecutorActivity(limit: number): Promise<ExecutorActivityRecord[]> {
    const result = await this.pool.query(
      `SELECT lease_owner,
              count(*)::integer AS total_attempts,
              count(*) FILTER (WHERE status = 'RUNNING')::integer AS running_attempts,
              count(*) FILTER (WHERE status = 'SUCCEEDED')::integer AS succeeded_attempts,
              count(*) FILTER (WHERE status = 'FAILED')::integer AS failed_attempts,
              count(*) FILTER (WHERE status = 'ABANDONED')::integer AS abandoned_attempts,
              avg(extract(epoch FROM (finished_at - claimed_at)) * 1000)
                FILTER (WHERE finished_at IS NOT NULL) AS average_attempt_duration_ms,
              max(claimed_at) AS last_claimed_at,
              max(finished_at) AS last_finished_at
       FROM step_attempts
       GROUP BY lease_owner
       ORDER BY max(claimed_at) DESC, lease_owner
       LIMIT $1`,
      [limit]
    );
    return result.rows.map((row) => ({
      workerId: row.lease_owner,
      totalAttempts: row.total_attempts,
      runningAttempts: row.running_attempts,
      succeededAttempts: row.succeeded_attempts,
      failedAttempts: row.failed_attempts,
      abandonedAttempts: row.abandoned_attempts,
      averageAttemptDurationMs: row.average_attempt_duration_ms === null
        ? null
        : Number(row.average_attempt_duration_ms),
      lastClaimedAt: row.last_claimed_at,
      lastFinishedAt: row.last_finished_at
    }));
  }

  async listDispatchableExecutionIds(limit: number): Promise<string[]> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 1_000) {
      throw new Error("limit must be an integer between 1 and 1000");
    }
    const result = await this.pool.query(
      `SELECT se.workflow_execution_id
       FROM step_executions se
       JOIN workflow_executions we ON we.id = se.workflow_execution_id
       WHERE se.status = 'READY' AND we.status = 'RUNNING'
       ORDER BY se.created_at, se.step_position, se.id
       LIMIT $1`,
      [limit]
    );
    return result.rows.map((row) => row.workflow_execution_id as string);
  }

  async claimNextStep(command: ClaimStepCommand): Promise<ClaimedStep | null> {
    this.validateLeaseDuration(command.leaseDurationMs);
    if (!command.workerId.trim()) throw new Error("workerId cannot be empty");
    return this.transaction(async (client) => {
      const result = await client.query(
        `SELECT se.*, wd.name AS definition_name, wd.version AS definition_version
         FROM step_executions se
         JOIN workflow_executions we ON we.id = se.workflow_execution_id
         JOIN workflow_definitions wd ON wd.id = we.workflow_definition_id
         WHERE se.status = 'READY'
           AND we.status = 'RUNNING'
           AND ($1::uuid IS NULL OR se.workflow_execution_id = $1::uuid)
         ORDER BY se.created_at, se.id
         FOR UPDATE OF se SKIP LOCKED
         LIMIT 1`,
        [command.executionId ?? null]
      );
      const row = result.rows[0];
      if (!row) return null;
      const leaseToken = randomUUID();
      const updated = await client.query(
        `UPDATE step_executions
         SET status = 'RUNNING', attempt = attempt + 1,
             lease_owner = $2, lease_token = $3,
             lease_expires_at = clock_timestamp() + ($4 * interval '1 millisecond'),
             started_at = COALESCE(started_at, clock_timestamp()), updated_at = clock_timestamp()
         WHERE id = $1 AND status = 'READY'
         RETURNING *`,
        [row.id, command.workerId, leaseToken, command.leaseDurationMs]
      );
      const claimedRow = { ...updated.rows[0], definition_name: row.definition_name, definition_version: row.definition_version };
      await client.query(
        `INSERT INTO step_attempts
           (id, step_execution_id, attempt, lease_owner, lease_token, status)
         VALUES ($1, $2, $3, $4, $5, 'RUNNING')`,
        [randomUUID(), row.id, claimedRow.attempt, command.workerId, leaseToken]
      );
      await this.appendEvent(client, row.workflow_execution_id, row.id, "STEP_CLAIMED", {
        stepName: row.step_name,
        attempt: claimedRow.attempt,
        leaseOwner: command.workerId,
        leaseExpiresAt: claimedRow.lease_expires_at.toISOString()
      });
      return this.mapClaimedStep(claimedRow);
    });
  }

  async heartbeatStep(stepId: string, leaseToken: string, leaseDurationMs: number): Promise<boolean> {
    this.validateLeaseDuration(leaseDurationMs);
    const result = await this.pool.query(
      `UPDATE step_executions
       SET lease_expires_at = clock_timestamp() + ($3 * interval '1 millisecond'),
           updated_at = clock_timestamp()
       WHERE id = $1 AND status = 'RUNNING' AND lease_token = $2
         AND lease_expires_at > clock_timestamp()
       RETURNING id`,
      [stepId, leaseToken, leaseDurationMs]
    );
    return result.rowCount === 1;
  }

  async completeStep(
    stepId: string,
    leaseToken: string,
    output: JsonValue
  ): Promise<WorkflowExecutionRecord> {
    return this.transaction(async (client) => {
      const current = await this.lockStepInWorkflowOrder(client, stepId);
      const completed = await client.query(
        `UPDATE step_executions
         SET status = 'COMPLETED', output = $2::jsonb, error = NULL,
             lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
             completed_at = clock_timestamp(), updated_at = clock_timestamp()
         WHERE id = $1 AND status = 'RUNNING' AND lease_token = $3
           AND lease_expires_at > clock_timestamp()
         RETURNING id`,
        [stepId, JSON.stringify(output), leaseToken]
      );
      if (completed.rowCount !== 1) throw this.staleLeaseError(stepId);
      await client.query(
        `UPDATE step_attempts
         SET status = 'SUCCEEDED', finished_at = clock_timestamp()
         WHERE step_execution_id = $1 AND lease_token = $2 AND status = 'RUNNING'`,
        [stepId, leaseToken]
      );
      await this.appendEvent(client, current.workflow_execution_id, stepId, "STEP_COMPLETED", {
        stepName: current.step_name,
        attempt: current.attempt
      });
      await this.advanceCompletedStep(client, current, "handler");
      return this.requireExecution(client, current.workflow_execution_id);
    });
  }

  async failStep(
    stepId: string,
    leaseToken: string,
    error: JsonValue
  ): Promise<WorkflowExecutionRecord> {
    return this.transaction(async (client) => {
      const current = await this.lockStepInWorkflowOrder(client, stepId);
      const errorName = this.errorName(error);
      const allowedNames = current.retryable_error_names as string[];
      const retryable =
        ["RUNNING", "WAITING"].includes(current.workflow_status) &&
        current.attempt < current.max_attempts &&
        (allowedNames.length === 0 || allowedNames.includes(errorName));
      const delayMs = Math.min(
        current.max_retry_delay_ms,
        Math.round(current.initial_retry_delay_ms * current.retry_multiplier ** (current.attempt - 1))
      );
      const fakeNow = this.options.retryClock?.() ?? null;

      let nextAttemptAt: Date | null = null;
      if (retryable) {
        const scheduled = await client.query(
          `UPDATE step_executions
           SET status = 'RETRY_SCHEDULED', error = $2::jsonb,
               lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
               next_attempt_at = COALESCE($4::timestamptz, clock_timestamp())
                 + ($5 * interval '1 millisecond'),
               updated_at = clock_timestamp()
           WHERE id = $1 AND status = 'RUNNING' AND lease_token = $3
             AND lease_expires_at > clock_timestamp()
           RETURNING next_attempt_at`,
          [stepId, JSON.stringify(error), leaseToken, fakeNow, delayMs]
        );
        if (scheduled.rowCount !== 1) throw this.staleLeaseError(stepId);
        nextAttemptAt = scheduled.rows[0].next_attempt_at;
      } else {
        const failed = await client.query(
          `UPDATE step_executions
           SET status = 'FAILED', error = $2::jsonb,
               lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
               next_attempt_at = NULL, updated_at = clock_timestamp()
           WHERE id = $1 AND status = 'RUNNING' AND lease_token = $3
             AND lease_expires_at > clock_timestamp()
           RETURNING id`,
          [stepId, JSON.stringify(error), leaseToken]
        );
        if (failed.rowCount !== 1) throw this.staleLeaseError(stepId);
      }
      await client.query(
        `UPDATE step_attempts
         SET status = 'FAILED', error = $3::jsonb, finished_at = clock_timestamp()
         WHERE step_execution_id = $1 AND lease_token = $2 AND status = 'RUNNING'`,
        [stepId, leaseToken, JSON.stringify(error)]
      );
      await this.appendEvent(client, current.workflow_execution_id, stepId, "STEP_FAILED", {
        stepName: current.step_name,
        attempt: current.attempt,
        error
      });
      if (retryable && nextAttemptAt) {
        await this.appendEvent(client, current.workflow_execution_id, stepId, "STEP_RETRY_SCHEDULED", {
          stepName: current.step_name,
          failedAttempt: current.attempt,
          nextAttemptAt: nextAttemptAt.toISOString(),
          delayMs,
          errorName
        });
        return this.requireExecution(client, current.workflow_execution_id);
      }
      const failedWorkflow = await client.query(
        `UPDATE workflow_executions
         SET status = 'FAILED', updated_at = clock_timestamp(), completed_at = clock_timestamp()
         WHERE id = $1 AND status IN ('RUNNING', 'WAITING')
         RETURNING id`,
        [current.workflow_execution_id]
      );
      if (failedWorkflow.rowCount === 1) {
        await this.appendEvent(client, current.workflow_execution_id, null, "WORKFLOW_FAILED", {
          failedStep: current.step_name
        });
      }
      return this.requireExecution(client, current.workflow_execution_id);
    });
  }

  async recoverExpiredLeases(limit: number): Promise<number> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 1_000) {
      throw new Error("Recovery limit must be an integer between 1 and 1000");
    }
    return this.transaction(async (client) => {
      const expired = await client.query(
        `SELECT * FROM step_executions
         WHERE status = 'RUNNING' AND lease_expires_at <= clock_timestamp()
         ORDER BY lease_expires_at, id
         FOR UPDATE SKIP LOCKED
         LIMIT $1`,
        [limit]
      );
      for (const row of expired.rows) {
        const oldToken = row.lease_token;
        await client.query(
          `UPDATE step_attempts
           SET status = 'ABANDONED', finished_at = clock_timestamp()
           WHERE step_execution_id = $1 AND lease_token = $2 AND status = 'RUNNING'`,
          [row.id, oldToken]
        );
        await client.query(
          `UPDATE step_executions
           SET status = 'READY', lease_owner = NULL, lease_token = NULL,
               lease_expires_at = NULL, updated_at = clock_timestamp()
           WHERE id = $1 AND status = 'RUNNING' AND lease_token = $2
             AND lease_expires_at <= clock_timestamp()`,
          [row.id, oldToken]
        );
        await this.appendEvent(client, row.workflow_execution_id, row.id, "STEP_LEASE_EXPIRED", {
          stepName: row.step_name,
          attempt: row.attempt,
          leaseOwner: row.lease_owner,
          leaseToken: oldToken
        });
        await this.appendEvent(client, row.workflow_execution_id, row.id, "STEP_READY", {
          stepName: row.step_name,
          recoveredFromAttempt: row.attempt
        });
      }
      return expired.rowCount ?? 0;
    });
  }

  async promoteDueRetries(limit: number, now?: Date): Promise<number> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 1_000) {
      throw new Error("Scheduler limit must be an integer between 1 and 1000");
    }
    const cutoff = now ?? this.options.retryClock?.() ?? null;
    return this.transaction(async (client) => {
      const due = await client.query(
        `SELECT * FROM step_executions
         WHERE status = 'RETRY_SCHEDULED'
           AND next_attempt_at <= COALESCE($2::timestamptz, clock_timestamp())
         ORDER BY next_attempt_at, id
         FOR UPDATE SKIP LOCKED
         LIMIT $1`,
        [limit, cutoff]
      );
      for (const row of due.rows) {
        await client.query(
          `UPDATE step_executions
           SET status = 'READY', next_attempt_at = NULL, updated_at = clock_timestamp()
           WHERE id = $1 AND status = 'RETRY_SCHEDULED'
             AND next_attempt_at <= COALESCE($2::timestamptz, clock_timestamp())`,
          [row.id, cutoff]
        );
        await this.appendEvent(client, row.workflow_execution_id, row.id, "STEP_READY", {
          stepName: row.step_name,
          retryAfterAttempt: row.attempt
        });
      }
      return due.rowCount ?? 0;
    });
  }

  async recordStepEffect(
    stepId: string,
    leaseToken: string,
    effectName: string,
    payload: JsonValue
  ): Promise<IdempotentEffectRecord> {
    if (!effectName.trim() || effectName.length > 128) {
      throw new Error("effectName must contain between 1 and 128 characters");
    }
    return this.transaction(async (client) => {
      const step = await this.lockStepInWorkflowOrder(client, stepId);
      const validLease = await client.query(
        `SELECT 1 FROM step_executions
         WHERE id = $1 AND status = 'RUNNING' AND lease_token = $2
           AND lease_expires_at > clock_timestamp()`,
        [stepId, leaseToken]
      );
      if (validLease.rowCount !== 1) throw this.staleLeaseError(stepId);

      const idempotencyKey = `${stepId}:${effectName}`;
      const requestFingerprint = this.fingerprint(payload);
      const inserted = await client.query(
        `INSERT INTO step_effects
           (id, step_execution_id, effect_name, idempotency_key, request_fingerprint, payload)
         VALUES ($1, $2, $3, $4, $5, $6::jsonb)
         ON CONFLICT (step_execution_id, effect_name) DO NOTHING
         RETURNING *`,
        [randomUUID(), stepId, effectName, idempotencyKey, requestFingerprint, JSON.stringify(payload)]
      );
      if (inserted.rows[0]) {
        await this.appendEvent(client, step.workflow_execution_id, stepId, "STEP_EFFECT_RECORDED", {
          effectId: inserted.rows[0].id,
          effectName,
          idempotencyKey
        });
        return this.mapEffect(inserted.rows[0], false);
      }

      const existing = await client.query(
        `SELECT * FROM step_effects
         WHERE step_execution_id = $1 AND effect_name = $2`,
        [stepId, effectName]
      );
      const row = existing.rows[0];
      if (!row) throw new Error("Idempotent effect disappeared after uniqueness conflict");
      if (row.request_fingerprint !== requestFingerprint) {
        throw new ConflictError(
          `Effect ${effectName} for step ${stepId} was already recorded with different input`
        );
      }
      return this.mapEffect(row, true);
    });
  }

  async scheduleStepTimer(
    stepId: string,
    leaseToken: string,
    durationMs: number
  ): Promise<WorkflowExecutionRecord> {
    if (!Number.isInteger(durationMs) || durationMs < 1 || durationMs > 365 * 86_400_000) {
      throw new Error("durationMs must be an integer between 1 and 31536000000");
    }
    return this.transaction(async (client) => {
      const current = await this.lockStepInWorkflowOrder(client, stepId);
      const timerToken = randomUUID();
      const fakeNow = this.options.timerClock?.() ?? null;
      const scheduled = await client.query(
        `UPDATE step_executions
         SET status = 'WAITING', wake_at = COALESCE($3::timestamptz, clock_timestamp())
               + ($4 * interval '1 millisecond'),
             timer_token = $5,
             lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
             updated_at = clock_timestamp()
         WHERE id = $1 AND status = 'RUNNING' AND lease_token = $2
           AND lease_expires_at > clock_timestamp()
         RETURNING wake_at`,
        [stepId, leaseToken, fakeNow, durationMs, timerToken]
      );
      if (scheduled.rowCount !== 1) throw this.staleLeaseError(stepId);
      await client.query(
        `UPDATE step_attempts
         SET status = 'SUCCEEDED', finished_at = clock_timestamp()
         WHERE step_execution_id = $1 AND lease_token = $2 AND status = 'RUNNING'`,
        [stepId, leaseToken]
      );
      const workflowStatus = await this.refreshWorkflowActivityStatus(client, current.workflow_execution_id);
      await this.appendEvent(client, current.workflow_execution_id, stepId, "STEP_TIMER_SCHEDULED", {
        stepName: current.step_name,
        durationMs,
        wakeAt: scheduled.rows[0].wake_at.toISOString(),
        timerToken
      });
      if (workflowStatus === "WAITING") {
        await this.appendEvent(client, current.workflow_execution_id, null, "WORKFLOW_WAITING", {
          waitingStep: current.step_name,
          wakeAt: scheduled.rows[0].wake_at.toISOString()
        });
      }
      return this.requireExecution(client, current.workflow_execution_id);
    });
  }

  async wakeDueTimers(limit: number, now?: Date): Promise<number> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 1_000) {
      throw new Error("Timer scheduler limit must be an integer between 1 and 1000");
    }
    const cutoff = now ?? this.options.timerClock?.() ?? null;
    return this.transaction(async (client) => {
      const candidates = await client.query(
        `SELECT se.* FROM step_executions se
         JOIN workflow_executions we ON we.id = se.workflow_execution_id
         WHERE se.status = 'WAITING'
           AND we.status IN ('RUNNING', 'WAITING')
           AND se.wake_at <= COALESCE($2::timestamptz, clock_timestamp())
         ORDER BY se.wake_at, se.id
         FOR UPDATE OF we SKIP LOCKED
         LIMIT $1`,
        [limit, cutoff]
      );
      let woken = 0;
      for (const candidate of candidates.rows) {
        const locked = await client.query(
          "SELECT * FROM step_executions WHERE id = $1 FOR UPDATE",
          [candidate.id]
        );
        const row = locked.rows[0];
        if (!row) continue;
        const completed = await client.query(
          `UPDATE step_executions
           SET status = 'COMPLETED', output = input, wake_at = NULL, timer_token = NULL,
               completed_at = clock_timestamp(), updated_at = clock_timestamp()
           WHERE id = $1 AND status = 'WAITING' AND timer_token = $2
             AND wake_at <= COALESCE($3::timestamptz, clock_timestamp())
           RETURNING id`,
          [row.id, row.timer_token, cutoff]
        );
        if (completed.rowCount !== 1) continue;
        woken += 1;
        await this.appendEvent(client, row.workflow_execution_id, row.id, "STEP_TIMER_FIRED", {
          stepName: row.step_name,
          timerToken: row.timer_token,
          scheduledWakeAt: row.wake_at.toISOString()
        });
        await this.appendEvent(client, row.workflow_execution_id, row.id, "STEP_COMPLETED", {
          stepName: row.step_name,
          attempt: row.attempt,
          completionSource: "timer"
        });

        await this.advanceCompletedStep(client, row, "timer");
      }
      return woken;
    });
  }

  async waitStepForEvent(
    stepId: string,
    leaseToken: string,
    eventName: string
  ): Promise<WorkflowExecutionRecord> {
    const normalizedName = eventName.trim();
    if (!normalizedName || normalizedName.length > 128) {
      throw new Error("eventName must contain between 1 and 128 characters");
    }
    return this.transaction(async (client) => {
      const current = await this.lockStepInWorkflowOrder(client, stepId);
      const validLease = await client.query(
        `SELECT 1 FROM step_executions
         WHERE id = $1 AND status = 'RUNNING' AND lease_token = $2
           AND lease_expires_at > clock_timestamp()`,
        [stepId, leaseToken]
      );
      if (validLease.rowCount !== 1) throw this.staleLeaseError(stepId);

      const buffered = await client.query(
        `SELECT * FROM external_events
         WHERE workflow_execution_id = $1 AND event_name = $2
           AND consumed_by_step_execution_id IS NULL
         ORDER BY created_at, id
         FOR UPDATE SKIP LOCKED
         LIMIT 1`,
        [current.workflow_execution_id, normalizedName]
      );
      await client.query(
        `UPDATE step_attempts
         SET status = 'SUCCEEDED', finished_at = clock_timestamp()
         WHERE step_execution_id = $1 AND lease_token = $2 AND status = 'RUNNING'`,
        [stepId, leaseToken]
      );

      if (buffered.rows[0]) {
        const event = buffered.rows[0];
        const output = this.eventResumeValue(current.input, normalizedName, event.payload);
        await client.query(
          `UPDATE external_events
           SET consumed_by_step_execution_id = $2, consumed_at = clock_timestamp()
           WHERE id = $1 AND consumed_by_step_execution_id IS NULL`,
          [event.id, stepId]
        );
        await client.query(
          `UPDATE step_executions
           SET status = 'COMPLETED', output = $2::jsonb,
               lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
               completed_at = clock_timestamp(), updated_at = clock_timestamp()
           WHERE id = $1 AND status = 'RUNNING' AND lease_token = $3`,
          [stepId, JSON.stringify(output), leaseToken]
        );
        await this.appendEvent(client, current.workflow_execution_id, stepId, "EXTERNAL_EVENT_CONSUMED", {
          externalEventId: event.id,
          eventName: normalizedName,
          consumptionPolicy: "buffer-before-wait"
        });
        await this.appendEvent(client, current.workflow_execution_id, stepId, "STEP_COMPLETED", {
          stepName: current.step_name,
          attempt: current.attempt,
          completionSource: "buffered-event"
        });
        await this.advanceAfterEvent(client, current);
      } else {
        const waitToken = randomUUID();
        const waiting = await client.query(
          `UPDATE step_executions
           SET status = 'WAITING', waiting_event_name = $3, event_wait_token = $4,
               lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
               updated_at = clock_timestamp()
           WHERE id = $1 AND status = 'RUNNING' AND lease_token = $2
           RETURNING id`,
          [stepId, leaseToken, normalizedName, waitToken]
        );
        if (waiting.rowCount !== 1) throw this.staleLeaseError(stepId);
        const workflowStatus = await this.refreshWorkflowActivityStatus(client, current.workflow_execution_id);
        await this.appendEvent(client, current.workflow_execution_id, stepId, "STEP_EVENT_WAITING", {
          stepName: current.step_name,
          eventName: normalizedName,
          waitToken
        });
        if (workflowStatus === "WAITING") {
          await this.appendEvent(client, current.workflow_execution_id, null, "WORKFLOW_WAITING", {
            waitingStep: current.step_name,
            eventName: normalizedName
          });
        }
      }
      return this.requireExecution(client, current.workflow_execution_id);
    });
  }

  async publishExternalEvent(command: PublishEventCommand): Promise<ExternalEventRecord> {
    const eventName = command.eventName.trim();
    if (!eventName || eventName.length > 128) {
      throw new Error("eventName must contain between 1 and 128 characters");
    }
    if (!command.deduplicationKey.trim() || command.deduplicationKey.length > 256) {
      throw new Error("deduplicationKey must contain between 1 and 256 characters");
    }
    return this.transaction(async (client) => {
      const workflow = await client.query(
        "SELECT * FROM workflow_executions WHERE id = $1 FOR UPDATE",
        [command.workflowExecutionId]
      );
      const workflowRow = workflow.rows[0];
      if (!workflowRow) throw new NotFoundError(`Execution ${command.workflowExecutionId} does not exist`);
      const requestFingerprint = this.fingerprint(command.payload);
      const priorDelivery = await client.query(
        `SELECT * FROM external_events
         WHERE workflow_execution_id = $1 AND event_name = $2 AND deduplication_key = $3
         FOR UPDATE`,
        [command.workflowExecutionId, eventName, command.deduplicationKey]
      );
      if (priorDelivery.rows[0]) {
        if (priorDelivery.rows[0].request_fingerprint !== requestFingerprint) {
          throw new ConflictError("Event deduplication key was already used with different payload");
        }
        return this.mapExternalEvent(priorDelivery.rows[0], true);
      }
      if (["COMPLETED", "FAILED", "CANCELLED"].includes(workflowRow.status)) {
        throw new ConflictError(`Cannot publish events to ${workflowRow.status} workflow execution`);
      }

      const waiter = await client.query(
        `SELECT * FROM step_executions
         WHERE workflow_execution_id = $1 AND status = 'WAITING'
           AND waiting_event_name = $2
         ORDER BY step_position
         FOR UPDATE
         LIMIT 1`,
        [command.workflowExecutionId, eventName]
      );
      const inserted = await client.query(
        `INSERT INTO external_events
           (id, workflow_execution_id, event_name, payload, deduplication_key, request_fingerprint)
         VALUES ($1, $2, $3, $4::jsonb, $5, $6)
         ON CONFLICT (workflow_execution_id, event_name, deduplication_key) DO NOTHING
         RETURNING *`,
        [
          randomUUID(),
          command.workflowExecutionId,
          eventName,
          JSON.stringify(command.payload),
          command.deduplicationKey,
          requestFingerprint
        ]
      );
      let event = inserted.rows[0];
      if (!event) throw new Error("External event insert unexpectedly conflicted while workflow lock was held");
      await this.appendEvent(client, command.workflowExecutionId, null, "EXTERNAL_EVENT_RECEIVED", {
        externalEventId: event.id,
        eventName,
        deduplicationKey: command.deduplicationKey
      });

      const waitingStep = waiter.rows[0];
      if (waitingStep && !event.consumed_by_step_execution_id) {
        const output = this.eventResumeValue(waitingStep.input, eventName, event.payload);
        const consumed = await client.query(
          `UPDATE external_events
           SET consumed_by_step_execution_id = $2, consumed_at = clock_timestamp()
           WHERE id = $1 AND consumed_by_step_execution_id IS NULL
           RETURNING *`,
          [event.id, waitingStep.id]
        );
        if (consumed.rowCount === 1) {
          event = consumed.rows[0];
          const completedStep = await client.query(
            `UPDATE step_executions
             SET status = 'COMPLETED', output = $2::jsonb,
                 waiting_event_name = NULL, event_wait_token = NULL,
                 completed_at = clock_timestamp(), updated_at = clock_timestamp()
             WHERE id = $1 AND status = 'WAITING' AND event_wait_token = $3`,
            [waitingStep.id, JSON.stringify(output), waitingStep.event_wait_token]
          );
          if (completedStep.rowCount !== 1) {
            throw new ConflictError(`Event wait ${waitingStep.id} is no longer active`);
          }
          await this.appendEvent(client, command.workflowExecutionId, waitingStep.id, "EXTERNAL_EVENT_CONSUMED", {
            externalEventId: event.id,
            eventName,
            consumptionPolicy: "wait-before-publish"
          });
          await this.appendEvent(client, command.workflowExecutionId, waitingStep.id, "STEP_COMPLETED", {
            stepName: waitingStep.step_name,
            attempt: waitingStep.attempt,
            completionSource: "external-event"
          });
          await this.advanceAfterEvent(client, waitingStep);
        }
      } else {
        await this.appendEvent(client, command.workflowExecutionId, null, "EXTERNAL_EVENT_BUFFERED", {
          externalEventId: event.id,
          eventName
        });
      }
      return this.mapExternalEvent(event, false);
    });
  }

  private async advanceAfterEvent(
    client: PoolClient,
    step: Row
  ): Promise<void> {
    await this.advanceCompletedStep(client, step, "external-event");
  }

  private async advanceCompletedStep(
    client: PoolClient,
    step: Row,
    completionSource: string
  ): Promise<void> {
    const workflow = await client.query(
      "SELECT status FROM workflow_executions WHERE id = $1",
      [step.workflow_execution_id]
    );
    if (!["RUNNING", "WAITING"].includes(workflow.rows[0]?.status)) return;

    const successors = await client.query(
      `SELECT se.* FROM step_execution_dependencies edge
       JOIN step_executions se ON se.id = edge.step_execution_id
       WHERE edge.predecessor_step_execution_id = $1
       ORDER BY se.step_position
       FOR UPDATE OF se`,
      [step.id]
    );
    for (const successor of successors.rows) {
      if (successor.status !== "PENDING") continue;
      const dependencies = await client.query(
        `SELECT edge.predecessor_step_name, predecessor.output, predecessor.status
         FROM step_execution_dependencies edge
         JOIN step_executions predecessor ON predecessor.id = edge.predecessor_step_execution_id
         WHERE edge.step_execution_id = $1
         ORDER BY edge.dependency_order`,
        [successor.id]
      );
      if (dependencies.rows.some((dependency) => dependency.status !== "COMPLETED")) continue;
      const input: JsonValue = dependencies.rows.length === 1
        ? dependencies.rows[0].output
        : Object.fromEntries(dependencies.rows.map((dependency) => [
            dependency.predecessor_step_name,
            dependency.output
          ])) as JsonValue;
      const activated = await client.query(
        `UPDATE step_executions
         SET status = 'READY', input = $2::jsonb, updated_at = clock_timestamp()
         WHERE id = $1 AND status = 'PENDING'
         RETURNING id`,
        [successor.id, JSON.stringify(input)]
      );
      if (activated.rowCount === 1) {
        await this.appendEvent(client, step.workflow_execution_id, successor.id, "STEP_READY", {
          stepName: successor.step_name,
          dependsOn: dependencies.rows.map((dependency) => dependency.predecessor_step_name),
          resumedBy: completionSource
        });
      }
    }

    const incomplete = await client.query(
      `SELECT 1 FROM step_executions
       WHERE workflow_execution_id = $1 AND status <> 'COMPLETED' LIMIT 1`,
      [step.workflow_execution_id]
    );
    if (incomplete.rowCount !== 0) {
      await this.refreshWorkflowActivityStatus(client, step.workflow_execution_id);
      return;
    }

    const terminals = await client.query(
      `SELECT terminal.step_name, terminal.output
       FROM step_executions terminal
       WHERE terminal.workflow_execution_id = $1
         AND NOT EXISTS (
           SELECT 1 FROM step_execution_dependencies edge
           WHERE edge.predecessor_step_execution_id = terminal.id
         )
       ORDER BY terminal.step_position`,
      [step.workflow_execution_id]
    );
    const output: JsonValue = terminals.rows.length === 1
      ? terminals.rows[0].output
      : Object.fromEntries(terminals.rows.map((terminal) => [terminal.step_name, terminal.output])) as JsonValue;
    const completed = await client.query(
      `UPDATE workflow_executions
       SET status = 'COMPLETED', output = $2::jsonb,
           updated_at = clock_timestamp(), completed_at = clock_timestamp()
       WHERE id = $1 AND status IN ('RUNNING', 'WAITING')
       RETURNING id`,
      [step.workflow_execution_id, JSON.stringify(output)]
    );
    if (completed.rowCount === 1) {
      await this.appendEvent(client, step.workflow_execution_id, null, "WORKFLOW_COMPLETED", {
        completionSource,
        terminalSteps: terminals.rows.map((terminal) => terminal.step_name)
      });
    }
  }

  private async refreshWorkflowActivityStatus(
    client: PoolClient,
    workflowExecutionId: string
  ): Promise<"RUNNING" | "WAITING"> {
    const activity = await client.query(
      `SELECT EXISTS (
         SELECT 1 FROM step_executions
         WHERE workflow_execution_id = $1
           AND status IN ('READY', 'RUNNING', 'RETRY_SCHEDULED')
       ) AS active`,
      [workflowExecutionId]
    );
    const status = activity.rows[0]?.active ? "RUNNING" : "WAITING";
    const updated = await client.query(
      `UPDATE workflow_executions SET status = $2, updated_at = clock_timestamp()
       WHERE id = $1 AND status IN ('RUNNING', 'WAITING') RETURNING status`,
      [workflowExecutionId, status]
    );
    if (updated.rowCount !== 1) throw new ConflictError(`Workflow ${workflowExecutionId} is not active`);
    return status;
  }

  private eventResumeValue(previous: JsonValue, eventName: string, payload: JsonValue): JsonValue {
    return { previous, event: { name: eventName, payload } };
  }

  private async lockStepInWorkflowOrder(client: PoolClient, stepId: string): Promise<Row> {
    const lookup = await client.query(
      "SELECT workflow_execution_id FROM step_executions WHERE id = $1",
      [stepId]
    );
    const workflowId = lookup.rows[0]?.workflow_execution_id;
    if (!workflowId) throw new NotFoundError(`Step ${stepId} does not exist`);
    const workflow = await client.query(
      "SELECT status FROM workflow_executions WHERE id = $1 FOR UPDATE",
      [workflowId]
    );
    const step = await client.query("SELECT * FROM step_executions WHERE id = $1 FOR UPDATE", [stepId]);
    if (!step.rows[0]) throw new NotFoundError(`Step ${stepId} does not exist`);
    return { ...step.rows[0], workflow_status: workflow.rows[0]?.status };
  }

  private async requireExecution(client: PoolClient, id: string): Promise<WorkflowExecutionRecord> {
    const result = await client.query(
      `SELECT we.*, wd.name AS definition_name, wd.version AS definition_version
       FROM workflow_executions we
       JOIN workflow_definitions wd ON wd.id = we.workflow_definition_id
       WHERE we.id = $1`,
      [id]
    );
    if (!result.rows[0]) throw new NotFoundError(`Execution ${id} does not exist`);
    return this.mapExecution(result.rows[0]);
  }

  private async appendEvent(
    client: PoolClient,
    executionId: string,
    stepId: string | null,
    eventType: string,
    payload: JsonValue
  ): Promise<void> {
    await client.query(
      `INSERT INTO workflow_events
         (workflow_execution_id, step_execution_id, event_type, payload)
       VALUES ($1, $2, $3, $4::jsonb)`,
      [executionId, stepId, eventType, JSON.stringify(payload)]
    );
  }

  private async transaction<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
    const client = await this.pool.connect();
    try {
      await client.query("BEGIN");
      const result = await fn(client);
      await client.query("COMMIT");
      return result;
    } catch (error) {
      try {
        await client.query("ROLLBACK");
      } catch {
        // Preserve the operation's original error. A broken connection commonly
        // makes rollback fail too, and that cleanup error is less actionable.
      }
      throw error;
    } finally {
      client.release();
    }
  }

  private mapExecution(row: Row): WorkflowExecutionRecord {
    return {
      id: row.id,
      definitionId: row.workflow_definition_id,
      definitionName: row.definition_name,
      definitionVersion: row.definition_version,
      status: row.status,
      input: row.input,
      output: row.output,
      idempotencyKey: row.idempotency_key,
      createdAt: row.created_at,
      updatedAt: row.updated_at,
      completedAt: row.completed_at
    };
  }

  private mapStep(row: Row): StepExecutionRecord {
    return {
      id: row.id,
      workflowExecutionId: row.workflow_execution_id,
      stepName: row.step_name,
      position: row.step_position,
      dependencies: row.dependencies ?? [],
      status: row.status,
      attempt: row.attempt,
      input: row.input,
      output: row.output,
      error: row.error,
      idempotencyKey: row.idempotency_key,
      maxAttempts: row.max_attempts,
      nextAttemptAt: row.next_attempt_at,
      wakeAt: row.wake_at,
      startedAt: row.started_at,
      completedAt: row.completed_at,
      createdAt: row.created_at,
      updatedAt: row.updated_at
    };
  }

  private mapClaimedStep(row: Row): ClaimedStep {
    return {
      ...this.mapStep(row),
      definitionName: row.definition_name,
      definitionVersion: row.definition_version,
      input: row.input,
      leaseOwner: row.lease_owner,
      leaseToken: row.lease_token,
      leaseExpiresAt: row.lease_expires_at
    };
  }

  private mapEffect(row: Row, reused: boolean): IdempotentEffectRecord {
    return {
      id: row.id,
      idempotencyKey: row.idempotency_key,
      effectName: row.effect_name,
      payload: row.payload,
      createdAt: row.created_at,
      reused
    };
  }

  private mapExternalEvent(row: Row, reused: boolean): ExternalEventRecord {
    return {
      id: row.id,
      workflowExecutionId: row.workflow_execution_id,
      eventName: row.event_name,
      payload: row.payload,
      deduplicationKey: row.deduplication_key,
      consumedByStepExecutionId: row.consumed_by_step_execution_id,
      createdAt: row.created_at,
      consumedAt: row.consumed_at,
      reused
    };
  }

  private validateLeaseDuration(value: number): void {
    if (!Number.isInteger(value) || value < 1_000 || value > 15 * 60_000) {
      throw new Error("leaseDurationMs must be an integer between 1000 and 900000");
    }
  }

  private normalizeRetryPolicy(policy?: RetryPolicy): RetryPolicy {
    return policy ?? {
      maxAttempts: 1,
      initialDelayMs: 0,
      multiplier: 1,
      maxDelayMs: 0,
      retryableErrorNames: []
    };
  }

  private errorName(error: JsonValue): string {
    if (error && !Array.isArray(error) && typeof error === "object" && typeof error.name === "string") {
      return error.name;
    }
    return "UnknownError";
  }

  private staleLeaseError(stepId: string): ConflictError {
    return new ConflictError(`Lease for step ${stepId} is missing, expired, or no longer owned by this worker`);
  }

  private statusCounts<const S extends readonly string[]>(
    statuses: S,
    rows: Row[]
  ): Record<S[number], number> {
    const counts = Object.fromEntries(statuses.map((status) => [status, 0])) as Record<S[number], number>;
    for (const row of rows) {
      if (typeof row.status === "string" && row.status in counts) {
        counts[row.status as S[number]] = Number(row.count);
      }
    }
    return counts;
  }

  private mapDurationMetric(row: Row): DurationMetricSummary {
    const numberOrNull = (value: unknown) => value === null || value === undefined ? null : Number(value);
    return {
      count: Number(row.count),
      minimumMs: numberOrNull(row.minimum_ms),
      averageMs: numberOrNull(row.average_ms),
      p50Ms: numberOrNull(row.p50_ms),
      p95Ms: numberOrNull(row.p95_ms),
      p99Ms: numberOrNull(row.p99_ms),
      maximumMs: numberOrNull(row.maximum_ms)
    };
  }

  private redactHistoryPayload(value: unknown): unknown {
    if (Array.isArray(value)) return value.map((item) => this.redactHistoryPayload(item));
    if (value === null || typeof value !== "object") return value;
    const sensitive = new Set(["leaseToken", "waitToken", "timerToken", "eventWaitToken"]);
    return Object.fromEntries(
      Object.entries(value as Record<string, unknown>)
        .filter(([key]) => !sensitive.has(key))
        .map(([key, item]) => [key, this.redactHistoryPayload(item)])
    );
  }

  private fingerprint(value: JsonValue | Record<string, unknown>): string {
    return createHash("sha256").update(this.canonicalJson(value)).digest("hex");
  }

  private canonicalJson(value: unknown): string {
    if (value === null || typeof value !== "object") return JSON.stringify(value);
    if (Array.isArray(value)) return `[${value.map((item) => this.canonicalJson(item)).join(",")}]`;
    const object = value as Record<string, unknown>;
    return `{${Object.keys(object).sort().map((key) => `${JSON.stringify(key)}:${this.canonicalJson(object[key])}`).join(",")}}`;
  }
}
