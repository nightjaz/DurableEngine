import { DurableEngine } from "@durable-engine/core";
import { exampleWorkflows } from "@durable-engine/examples";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;

describeWithDatabase("durable sequential workflow", () => {
  const pool = new Pool({ connectionString: databaseUrl });

  beforeAll(async () => {
    await migrate(pool);
  });

  beforeEach(async () => {
    await pool.query("TRUNCATE workflow_events, step_executions, workflow_executions, workflow_definitions CASCADE");
  });

  afterAll(async () => {
    await pool.end();
  });

  async function newEngine() {
    const engine = new DurableEngine(new PostgresExecutionStore(pool), exampleWorkflows);
    await engine.initialize();
    return engine;
  }

  it("continues after an application restart without recomputing completed steps", async () => {
    let engine = await newEngine();
    const started = await engine.start({
      workflowName: "document-pipeline",
      input: { document: "  durable execution survives a restart  " }
    });

    await engine.executeNext(started.id);
    let steps = await engine.listSteps(started.id);
    expect(steps.map((step) => step.status)).toEqual(["COMPLETED", "READY", "PENDING"]);
    expect(steps[0]?.attempt).toBe(1);

    // A new engine instance simulates the API process restarting between steps.
    engine = await newEngine();
    await engine.executeNext(started.id);
    await engine.executeNext(started.id);

    const execution = await engine.getExecution(started.id);
    steps = await engine.listSteps(started.id);
    expect(execution?.status).toBe("COMPLETED");
    expect(steps.map((step) => step.status)).toEqual(["COMPLETED", "COMPLETED", "COMPLETED"]);
    expect(steps.map((step) => step.attempt)).toEqual([1, 1, 1]);
    expect(execution?.output).toMatchObject({ generatedBy: "generate-report" });
  });

  it("deduplicates concurrent logical starts with an idempotency key", async () => {
    const engine = await newEngine();
    const command = {
      workflowName: "document-pipeline",
      input: { document: "same request" },
      idempotencyKey: "request-42"
    } as const;
    const results = await Promise.all(Array.from({ length: 10 }, () => engine.start(command)));
    expect(new Set(results.map((execution) => execution.id)).size).toBe(1);

    await expect(engine.start({ ...command, input: { document: "different" } })).rejects.toMatchObject({
      code: "CONFLICT"
    });
  });
});
