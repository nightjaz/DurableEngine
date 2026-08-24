import { DurableEngine, type ExecutionAdapter, type WorkflowDefinition } from "@durable-engine/core";
import { documentPipeline } from "@durable-engine/examples";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { buildApi } from "../../apps/api/src/app.js";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;
const token = "executor-test-token-that-is-at-least-32-characters";

describeWithDatabase("generic execution adapter", () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 30 });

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

  async function initializedEngine(definitions: readonly WorkflowDefinition[]) {
    const engine = new DurableEngine(new PostgresExecutionStore(pool), definitions);
    await engine.initialize();
    return engine;
  }

  it("authenticates the bounded executor and fences duplicate deliveries", async () => {
    const handler = vi.fn((input) => input);
    const singleStep: WorkflowDefinition = {
      name: "single-dispatch",
      version: 1,
      steps: [{ name: "only-step", run: handler }]
    };
    const engine = await initializedEngine([singleStep]);
    const execution = await engine.start({ workflowName: singleStep.name, input: { value: 1 } });
    const app = buildApi(engine, { internalApiToken: token, logger: false });
    try {
      const unauthorized = await app.inject({
        method: "POST",
        url: `/internal/executions/${execution.id}/run-next`,
        payload: {}
      });
      expect(unauthorized.statusCode).toBe(401);

      const deliveries = await Promise.all(
        Array.from({ length: 20 }, () => app.inject({
          method: "POST",
          url: `/internal/executions/${execution.id}/run-next`,
          headers: { authorization: `Bearer ${token}` },
          payload: {}
        }))
      );
      expect(deliveries.every((response) => response.statusCode === 200)).toBe(true);
      expect(handler).toHaveBeenCalledTimes(1);
      expect((await engine.getExecution(execution.id))?.status).toBe("COMPLETED");
      const attempts = await pool.query(
        "SELECT count(*)::integer AS count FROM step_attempts WHERE step_execution_id = $1",
        [(await engine.listSteps(execution.id))[0]?.id]
      );
      expect(attempts.rows[0]?.count).toBe(1);
    } finally {
      await app.close();
    }
  });

  it("automatically starts work and uses scans to deliver each later READY step", async () => {
    const engine = await initializedEngine([documentPipeline]);
    const appHolder: { current?: ReturnType<typeof buildApi> } = {};
    const adapter: ExecutionAdapter = {
      dispatch: async ({ workflowExecutionId }) => {
        if (!appHolder.current) throw new Error("Test executor app is not ready");
        const response = await appHolder.current.inject({
          method: "POST",
          url: `/internal/executions/${workflowExecutionId}/run-next`,
          headers: { authorization: `Bearer ${token}` },
          payload: {}
        });
        if (response.statusCode !== 200) throw new Error(response.body);
      }
    };
    const app = buildApi(engine, { internalApiToken: token, executionAdapter: adapter, logger: false });
    appHolder.current = app;
    try {
      const started = await app.inject({
        method: "POST",
        url: "/v1/workflows/document-pipeline/executions",
        payload: { input: { document: "adapter pipeline" } }
      });
      expect(started.statusCode).toBe(201);
      const executionId = started.json().id as string;
      expect((await engine.listSteps(executionId)).map((step) => step.status)).toEqual([
        "COMPLETED", "READY", "PENDING"
      ]);

      for (let tick = 0; tick < 2; tick += 1) {
        const dispatched = await app.inject({
          method: "POST",
          url: "/internal/dispatch/ready",
          headers: { authorization: `Bearer ${token}` },
          payload: { limit: 10 }
        });
        expect(dispatched.statusCode).toBe(200);
        expect(dispatched.json()).toMatchObject({ attempted: 1, delivered: 1, failed: 0 });
      }
      expect((await engine.getExecution(executionId))?.status).toBe("COMPLETED");
    } finally {
      await app.close();
    }
  });

  it("keeps READY work durable when immediate delivery fails", async () => {
    const engine = await initializedEngine([documentPipeline]);
    const adapter: ExecutionAdapter = {
      dispatch: vi.fn(async () => {
        throw new Error("network unavailable");
      })
    };
    const app = buildApi(engine, { internalApiToken: token, executionAdapter: adapter, logger: false });
    try {
      const response = await app.inject({
        method: "POST",
        url: "/v1/workflows/document-pipeline/executions",
        payload: { input: { document: "survives failed delivery" } }
      });
      expect(response.statusCode).toBe(201);
      const executionId = response.json().id as string;
      expect((await engine.listSteps(executionId))[0]?.status).toBe("READY");

      const scan = await app.inject({
        method: "POST",
        url: "/internal/dispatch/ready",
        headers: { authorization: `Bearer ${token}` },
        payload: { limit: 10 }
      });
      expect(scan.json()).toMatchObject({ attempted: 1, delivered: 0, failed: 1 });
      expect(scan.json().failedWorkflowExecutionIds).toEqual([executionId]);
      expect((await engine.listSteps(executionId))[0]?.status).toBe("READY");
    } finally {
      await app.close();
    }
  });
});
