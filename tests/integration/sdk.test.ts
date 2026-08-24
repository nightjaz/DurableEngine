import { DurableEngine, type JsonValue } from "@durable-engine/core";
import { typedApprovalDemo } from "@durable-engine/examples";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { DurableClient, defineWorkflow, jsonSchema, run } from "@durable-engine/sdk";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { buildApi } from "../../apps/api/src/app.js";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;

describeWithDatabase("workflow SDK persistence and validation", () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 10 });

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

  it("validates input, waits for a typed event, and validates final output", async () => {
    const engine = new DurableEngine(new PostgresExecutionStore(pool), [typedApprovalDemo]);
    await engine.initialize();
    const app = buildApi(engine, {
      internalApiToken: "sdk-test-token-that-is-at-least-32-characters",
      logger: false
    });
    try {
      const client = new DurableClient({
        baseUrl: "https://engine.test",
        fetchImplementation: async (input, init) => {
          const url = new URL(String(input));
          const headers = init?.headers ? Object.fromEntries(new Headers(init.headers)) : undefined;
          const response = await app.inject({
            method: (init?.method ?? "GET") as "GET" | "POST",
            url: `${url.pathname}${url.search}`,
            ...(headers === undefined ? {} : { headers }),
            ...(typeof init?.body === "string" ? { payload: init.body } : {})
          });
          return new Response(response.body, { status: response.statusCode });
        }
      });
      const invalid = await app.inject({
        method: "POST",
        url: "/v1/workflows/typed-approval-demo/executions",
        payload: { input: { document: "" } }
      });
      expect(invalid.statusCode).toBe(400);
      expect(invalid.json()).toMatchObject({ error: "VALIDATION_ERROR" });

      const execution = await client.start(
        typedApprovalDemo,
        { document: "typed document" },
        { idempotencyKey: "typed-start-1" }
      );
      expect(execution.createdAt).toBeInstanceOf(Date);
      await engine.executeNext(execution.id);
      await engine.executeNext(execution.id);
      await client.publishEvent(
        execution.id,
        "manager.approved",
        { approvedBy: "Priya" },
        "typed-approval-1"
      );
      await engine.executeNext(execution.id);

      expect((await engine.getExecution(execution.id))?.output).toEqual({
        document: "typed document",
        approvalStatus: "approved",
        approvedBy: "Priya",
        published: true
      });
    } finally {
      await app.close();
    }
  });

  it("rejects a changed step revision without a workflow version bump", async () => {
    const definition = (revision: string) => defineWorkflow({
      name: "revision-guard",
      version: 1,
      steps: [run<JsonValue, JsonValue>("run", (input) => input, { revision })]
    });
    const store = new PostgresExecutionStore(pool);
    const first = new DurableEngine(store, [definition("1")]);
    await first.initialize();

    const changed = new DurableEngine(store, [definition("2")]);
    await expect(changed.initialize()).rejects.toMatchObject({ code: "CONFLICT" });
  });

  it("fails visibly when a final output violates its schema", async () => {
    const positive = jsonSchema<number>("positive-v1", (value) => {
      if (typeof value !== "number" || value <= 0) throw new Error("expected a positive number");
      return value;
    });
    const invalidOutput = defineWorkflow({
      name: "invalid-output",
      version: 1,
      outputSchema: positive,
      steps: [run<null, number>("produce", () => -1, { revision: "1" })]
    });
    const engine = new DurableEngine(new PostgresExecutionStore(pool), [invalidOutput]);
    await engine.initialize();
    const execution = await engine.start({ workflowName: invalidOutput.name, input: null });
    await engine.executeNext(execution.id);

    expect((await engine.getExecution(execution.id))?.status).toBe("FAILED");
    expect((await engine.listSteps(execution.id))[0]?.error).toMatchObject({
      message: expect.stringContaining("output validation failed")
    });
  });
});
