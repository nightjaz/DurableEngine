import { DurableEngine, type JsonValue, type WorkflowDefinition } from "@durable-engine/core";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { findInvariantViolations } from "../failure/invariants.js";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;

describeWithDatabase("durable DAG workflows", () => {
  const pool = new Pool({ connectionString: databaseUrl });

  beforeAll(async () => migrate(pool));
  beforeEach(async () => {
    await pool.query("TRUNCATE workflow_events, step_executions, workflow_executions, workflow_definitions CASCADE");
  });
  afterAll(async () => pool.end());

  it("runs fan-out concurrently and activates fan-in only after every dependency completes", async () => {
    let mergeInput: JsonValue | undefined;
    const definition: WorkflowDefinition = {
      name: "document-dag",
      version: 1,
      steps: [
        { name: "upload", dependsOn: [], run: (input) => ({ uploaded: input }) },
        {
          name: "ocr",
          dependsOn: ["upload"],
          run: async () => {
            await new Promise((resolve) => setTimeout(resolve, 30));
            return { text: "durable text" };
          }
        },
        {
          name: "metadata",
          dependsOn: ["upload"],
          run: async () => {
            await new Promise((resolve) => setTimeout(resolve, 30));
            return { pages: 4 };
          }
        },
        {
          name: "merge",
          dependsOn: ["ocr", "metadata"],
          run: (input) => {
            mergeInput = input;
            return { merged: input };
          }
        }
      ]
    };
    let engine = new DurableEngine(new PostgresExecutionStore(pool), [definition]);
    await engine.initialize();
    const execution = await engine.start({ workflowName: definition.name, input: { file: "sample.pdf" } });
    expect((await engine.listSteps(execution.id)).map((step) => step.status))
      .toEqual(["READY", "PENDING", "PENDING", "PENDING"]);

    await engine.executeNext(execution.id, { workerId: "upload-worker" });
    expect((await engine.listSteps(execution.id)).map((step) => step.status))
      .toEqual(["COMPLETED", "READY", "READY", "PENDING"]);
    expect(await engine.listDispatchableExecutionIds()).toEqual([execution.id, execution.id]);

    // Reconstructing the engine proves graph state is persisted rather than held in memory.
    engine = new DurableEngine(new PostgresExecutionStore(pool), [definition]);
    await engine.initialize();
    await Promise.all([
      engine.executeNext(execution.id, { workerId: "branch-a" }),
      engine.executeNext(execution.id, { workerId: "branch-b" })
    ]);
    expect((await engine.listSteps(execution.id)).map((step) => step.status))
      .toEqual(["COMPLETED", "COMPLETED", "COMPLETED", "READY"]);

    await engine.executeNext(execution.id, { workerId: "merge-worker" });
    expect(mergeInput).toEqual({ ocr: { text: "durable text" }, metadata: { pages: 4 } });
    expect((await engine.getExecution(execution.id))?.output).toEqual({ merged: mergeInput });
    expect(await findInvariantViolations(pool, execution.id)).toEqual([]);
  });

  it("supports multiple roots and deterministic multi-terminal output", async () => {
    const definition: WorkflowDefinition = {
      name: "multi-root-terminal",
      version: 1,
      steps: [
        { name: "left", dependsOn: [], run: () => "L" },
        { name: "right", dependsOn: [], run: () => "R" }
      ]
    };
    const engine = new DurableEngine(new PostgresExecutionStore(pool), [definition]);
    await engine.initialize();
    const execution = await engine.start({ workflowName: definition.name, input: null });
    expect(await engine.listDispatchableExecutionIds()).toEqual([execution.id, execution.id]);
    await Promise.all([engine.executeNext(execution.id), engine.executeNext(execution.id)]);
    expect((await engine.getExecution(execution.id))?.output).toEqual({ left: "L", right: "R" });
  });

  it("does not release descendants after a branch fails", async () => {
    const definition: WorkflowDefinition = {
      name: "failed-branch",
      version: 1,
      steps: [
        { name: "root", dependsOn: [], run: () => null },
        { name: "broken", dependsOn: ["root"], run: () => { throw new Error("boom"); } },
        { name: "descendant", dependsOn: ["broken"], run: () => "must-not-run" }
      ]
    };
    const engine = new DurableEngine(new PostgresExecutionStore(pool), [definition]);
    await engine.initialize();
    const execution = await engine.start({ workflowName: definition.name, input: null });
    await engine.executeNext(execution.id);
    await engine.executeNext(execution.id);
    expect((await engine.getExecution(execution.id))?.status).toBe("FAILED");
    expect((await engine.listSteps(execution.id)).map((step) => step.status))
      .toEqual(["COMPLETED", "FAILED", "PENDING"]);
    expect(await engine.listDispatchableExecutionIds()).toEqual([]);
  });
});
