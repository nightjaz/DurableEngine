import { DurableEngine, type StructuredLogRecord, type WorkflowDefinition } from "@durable-engine/core";
import { approvalDemo, documentPipeline } from "@durable-engine/examples";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { buildApi } from "../../apps/api/src/app.js";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;
const token = "observability-test-token-that-is-at-least-32-characters";

describeWithDatabase("history and observability", () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 20 });

  beforeAll(async () => {
    await migrate(pool);
  });

  beforeEach(async () => {
    await pool.query(
      `TRUNCATE external_events, workflow_events, step_effects, step_attempts,
       step_executions, workflow_executions, workflow_definitions CASCADE`
    );
  });

  afterAll(async () => {
    await pool.end();
  });

  it("paginates canonical history without gaps and redacts fencing tokens", async () => {
    const engine = new DurableEngine(new PostgresExecutionStore(pool), [documentPipeline]);
    await engine.initialize();
    const execution = await engine.start({
      workflowName: documentPipeline.name,
      input: { document: "observable document" }
    });
    for (let index = 0; index < documentPipeline.steps.length; index += 1) {
      await engine.executeNext(execution.id);
    }
    await pool.query(
      `INSERT INTO workflow_events (workflow_execution_id, event_type, payload)
       VALUES ($1, 'LEGACY_DIAGNOSTIC', $2::jsonb)`,
      [execution.id, JSON.stringify({ leaseToken: "secret", nested: { timerToken: "secret" }, safe: true })]
    );

    const app = buildApi(engine, { internalApiToken: token, logger: false });
    try {
      const collected: Array<{ id: string; payload: Record<string, unknown> }> = [];
      let cursor: string | null = null;
      do {
        const query: string = cursor === null ? "?limit=2" : `?limit=2&after=${cursor}`;
        const historyResponse = await app.inject({
          method: "GET",
          url: `/v1/executions/${execution.id}/history${query}`
        });
        expect(historyResponse.statusCode).toBe(200);
        const page: {
          events: Array<{ id: string; payload: Record<string, unknown> }>;
          nextCursor: string | null;
        } = historyResponse.json();
        collected.push(...page.events);
        cursor = page.nextCursor;
      } while (cursor !== null);

      const persisted = await pool.query(
        "SELECT id::text FROM workflow_events WHERE workflow_execution_id = $1 ORDER BY id",
        [execution.id]
      );
      expect(collected.map((event) => event.id)).toEqual(persisted.rows.map((row) => row.id));
      expect(new Set(collected.map((event) => event.id)).size).toBe(collected.length);
      const diagnostic = collected.at(-1)?.payload;
      expect(diagnostic).toEqual({ nested: {}, safe: true });

      const invalid = await app.inject({
        method: "GET",
        url: `/v1/executions/${execution.id}/history?after=not-a-cursor`
      });
      expect(invalid.statusCode).toBe(400);

      const invariant = await pool.query(
        `SELECT
           (SELECT count(*) FROM step_executions WHERE workflow_execution_id = $1 AND status = 'COMPLETED')::integer
             AS completed_steps,
           (SELECT count(*) FROM workflow_events WHERE workflow_execution_id = $1 AND event_type = 'STEP_COMPLETED')::integer
             AS completion_events,
           (SELECT count(*) FROM step_attempts sa JOIN step_executions se ON se.id = sa.step_execution_id
             WHERE se.workflow_execution_id = $1)::integer AS attempts,
           (SELECT count(*) FROM workflow_events WHERE workflow_execution_id = $1 AND event_type = 'STEP_CLAIMED')::integer
             AS claim_events`
        , [execution.id]
      );
      expect(invariant.rows[0]).toEqual({
        completed_steps: 3,
        completion_events: 3,
        attempts: 3,
        claim_events: 3
      });
    } finally {
      await app.close();
    }
  });

  it("reports vendor-neutral operational counts and duration distributions", async () => {
    let retryRuns = 0;
    const retryWorkflow: WorkflowDefinition = {
      name: "metrics-retry",
      version: 1,
      steps: [{
        name: "retry-once",
        retryPolicy: {
          maxAttempts: 2,
          initialDelayMs: 0,
          multiplier: 1,
          maxDelayMs: 0,
          retryableErrorNames: []
        },
        run: (input) => {
          retryRuns += 1;
          if (retryRuns === 1) throw new Error("first attempt fails");
          return input;
        }
      }]
    };
    const fatalWorkflow: WorkflowDefinition = {
      name: "metrics-fatal",
      version: 1,
      steps: [{ name: "fail", run: () => { throw new Error("fatal"); } }]
    };
    const recoverableWorkflow: WorkflowDefinition = {
      name: "metrics-recoverable",
      version: 1,
      steps: [{ name: "work", run: (input) => input }]
    };
    const store = new PostgresExecutionStore(pool);
    const engine = new DurableEngine(store, [
      documentPipeline,
      approvalDemo,
      retryWorkflow,
      fatalWorkflow,
      recoverableWorkflow
    ]);
    await engine.initialize();

    const completed = await engine.start({ workflowName: documentPipeline.name, input: { document: "metrics" } });
    for (let index = 0; index < 3; index += 1) await engine.executeNext(completed.id);

    const waiting = await engine.start({ workflowName: approvalDemo.name, input: { document: "waiting" } });
    await engine.executeNext(waiting.id);
    await engine.executeNext(waiting.id);

    const retried = await engine.start({ workflowName: retryWorkflow.name, input: null });
    await engine.executeNext(retried.id);
    await engine.promoteDueRetries();
    await engine.executeNext(retried.id);

    const failed = await engine.start({ workflowName: fatalWorkflow.name, input: null });
    await engine.executeNext(failed.id);

    const recovered = await engine.start({ workflowName: recoverableWorkflow.name, input: null });
    const claim = await store.claimNextStep({
      executionId: recovered.id,
      workerId: "expired-worker",
      leaseDurationMs: 1_000
    });
    await pool.query(
      "UPDATE step_executions SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1",
      [claim?.id]
    );
    expect(await engine.recoverExpiredLeases()).toBe(1);

    const app = buildApi(engine, { internalApiToken: token, logger: false });
    try {
      const unauthorized = await app.inject({ method: "GET", url: "/internal/metrics" });
      expect(unauthorized.statusCode).toBe(401);
      const response = await app.inject({
        method: "GET",
        url: "/internal/metrics",
        headers: { authorization: `Bearer ${token}` }
      });
      expect(response.statusCode).toBe(200);
      const metrics = response.json();
      expect(metrics.workflows).toMatchObject({ active: 1, waiting: 1, completed: 2, failed: 1 });
      expect(metrics.steps).toMatchObject({ ready: 1, waiting: 1, failed: 1 });
      expect(metrics.attempts).toEqual({
        total: 9,
        retries: 1,
        failures: 2,
        abandoned: 1,
        expiredLeases: 1
      });
      expect(metrics.durations.execution.count).toBe(3);
      expect(metrics.durations.queue.count).toBe(9);
      expect(metrics.durations.attempt.count).toBe(9);
      expect(metrics.durations.queue.p95Ms).toBeGreaterThanOrEqual(0);
    } finally {
      await app.close();
    }
  });

  it("emits structured identifiers and ignores logger failures", async () => {
    const records: StructuredLogRecord[] = [];
    const store = new PostgresExecutionStore(pool);
    const engine = new DurableEngine(store, [documentPipeline], {
      logger: { log: (record) => records.push(record) }
    });
    await engine.initialize();
    const execution = await engine.start({
      workflowName: documentPipeline.name,
      input: { document: "structured log" }
    });
    await engine.executeNext(execution.id);

    expect(records[0]).toMatchObject({
      event: "workflow.start_resolved",
      workflow_id: execution.id,
      status: "RUNNING"
    });
    expect(records[1]).toMatchObject({
      event: "step.transition",
      workflow_id: execution.id,
      step_id: expect.any(String),
      attempt: 1,
      status: "COMPLETED"
    });

    const noisyEngine = new DurableEngine(store, [documentPipeline], {
      logger: { log: () => { throw new Error("logger unavailable"); } }
    });
    await noisyEngine.initialize();
    const unaffected = await noisyEngine.start({
      workflowName: documentPipeline.name,
      input: { document: "logger cannot break execution" }
    });
    await noisyEngine.executeNext(unaffected.id);
    expect((await noisyEngine.listSteps(unaffected.id))[0]?.status).toBe("COMPLETED");
  });
});
