import { DurableEngine, type WorkflowDefinition } from "@durable-engine/core";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { buildApi } from "../../apps/api/src/app.js";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;
const token = "dashboard-test-token-that-is-at-least-32-characters";

describeWithDatabase("read-only operations dashboard", () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 20 });
  const store = new PostgresExecutionStore(pool);
  const completedWorkflow: WorkflowDefinition = {
    name: "dashboard-completed",
    version: 1,
    steps: [{ name: "finish", run: () => ({ ok: true }) }]
  };
  const failedWorkflow: WorkflowDefinition = {
    name: "dashboard-failed",
    version: 1,
    steps: [{ name: "explode", run: () => { throw new Error("dashboard failure"); } }]
  };
  const waitingWorkflow: WorkflowDefinition = {
    name: "dashboard-waiting",
    version: 1,
    steps: [{ name: "approval", run: (_input, context) => context.waitForEvent("approved") }]
  };
  const workflows = [completedWorkflow, failedWorkflow, waitingWorkflow];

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

  async function seededEngine() {
    const engine = new DurableEngine(store, workflows);
    await engine.initialize();
    const completed = await engine.start({ workflowName: completedWorkflow.name, input: null });
    await engine.executeNext(completed.id, { workerId: "executor-alpha" });
    const failed = await engine.start({ workflowName: failedWorkflow.name, input: null });
    await engine.executeNext(failed.id, { workerId: "executor-beta" });
    const waiting = await engine.start({ workflowName: waitingWorkflow.name, input: null });
    await engine.executeNext(waiting.id, { workerId: "executor-gamma" });
    return { engine, completed, failed, waiting };
  }

  it("serves a secured dashboard shell and static assets", async () => {
    const { engine } = await seededEngine();
    const app = buildApi(engine, { internalApiToken: token, logger: false });
    try {
      const page = await app.inject({ method: "GET", url: "/dashboard" });
      expect(page.statusCode).toBe(200);
      expect(page.headers["content-security-policy"]).toContain("frame-ancestors 'none'");
      expect(page.body).toContain("Durable Engine — Operations");
      expect(page.body).toContain("/dashboard/app.js");
      expect(page.body).toContain("http://127.0.0.1:3000/dashboard/og.png");

      const script = await app.inject({ method: "GET", url: "/dashboard/app.js" });
      expect(script.statusCode).toBe(200);
      expect(script.headers["content-type"]).toContain("text/javascript");
      expect(script.body).toContain("sessionStorage");
      const preview = await app.inject({ method: "GET", url: "/dashboard/og.png" });
      expect(preview.statusCode).toBe(200);
      expect(preview.headers["content-type"]).toContain("image/png");
    } finally {
      await app.close();
    }
  });

  it("authenticates and bounds workflow, execution, and executor queries", async () => {
    const { engine, failed } = await seededEngine();
    const app = buildApi(engine, { internalApiToken: token, logger: false });
    const authorization = { authorization: `Bearer ${token}` };
    try {
      const unauthorized = await app.inject({ method: "GET", url: "/internal/dashboard/executions" });
      expect(unauthorized.statusCode).toBe(401);

      const definitions = await app.inject({
        method: "GET", url: "/internal/dashboard/workflows?limit=10", headers: authorization
      });
      expect(definitions.statusCode).toBe(200);
      const workflowRows = definitions.json().workflows as Array<Record<string, unknown>>;
      expect(workflowRows).toHaveLength(3);
      expect(workflowRows.find((row) => row.name === failedWorkflow.name)).toMatchObject({
        executionCount: 1,
        failedExecutionCount: 1,
        stepCount: 1
      });

      const failures = await app.inject({
        method: "GET", url: "/internal/dashboard/executions?status=FAILED&limit=1", headers: authorization
      });
      expect(failures.statusCode).toBe(200);
      expect(failures.json().executions).toEqual([
        expect.objectContaining({ id: failed.id, status: "FAILED", definitionName: failedWorkflow.name })
      ]);

      const invalidStatus = await app.inject({
        method: "GET", url: "/internal/dashboard/executions?status=UNKNOWN", headers: authorization
      });
      expect(invalidStatus.statusCode).toBe(400);
      const unbounded = await app.inject({
        method: "GET", url: "/internal/dashboard/executors?limit=201", headers: authorization
      });
      expect(unbounded.statusCode).toBe(400);

      const executors = await app.inject({
        method: "GET", url: "/internal/dashboard/executors", headers: authorization
      });
      const executorRows = executors.json().executors as Array<Record<string, unknown>>;
      expect(executorRows.map((row) => row.workerId)).toEqual(
        expect.arrayContaining(["executor-alpha", "executor-beta", "executor-gamma"])
      );
      expect(JSON.stringify(executorRows)).not.toContain("leaseToken");
    } finally {
      await app.close();
    }
  });

  it("returns one execution's steps and redacted append-only history", async () => {
    const { engine, failed } = await seededEngine();
    await pool.query(
      `INSERT INTO workflow_events (workflow_execution_id, event_type, payload)
       VALUES ($1, 'LEGACY_TOKEN', $2::jsonb)`,
      [failed.id, JSON.stringify({ leaseToken: "secret", visible: true })]
    );
    const app = buildApi(engine, { internalApiToken: token, logger: false });
    try {
      const detail = await app.inject({
        method: "GET",
        url: `/internal/dashboard/executions/${failed.id}`,
        headers: { authorization: `Bearer ${token}` }
      });
      expect(detail.statusCode).toBe(200);
      const body = detail.json();
      expect(body.execution.status).toBe("FAILED");
      expect(body.steps).toEqual([expect.objectContaining({ stepName: "explode", status: "FAILED" })]);
      expect(body.history.events.some((event: { eventType: string }) => event.eventType === "WORKFLOW_FAILED")).toBe(true);
      expect(JSON.stringify(body.history)).not.toContain("secret");
      expect(JSON.stringify(body.history)).toContain("visible");
    } finally {
      await app.close();
    }
  });
});
