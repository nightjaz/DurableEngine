import {
  DurableEngine,
  SimulatedWorkerCrash,
  type EngineOptions,
  type JsonValue,
  type WorkflowDefinition
} from "@durable-engine/core";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;

describeWithDatabase("failure injection and crash recovery", () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 30 });
  const store = new PostgresExecutionStore(pool);

  beforeAll(async () => {
    await migrate(pool);
    await pool.query(`
      CREATE TABLE IF NOT EXISTS failure_test_effects (
        id uuid PRIMARY KEY,
        step_execution_id uuid NOT NULL,
        created_at timestamptz NOT NULL DEFAULT clock_timestamp()
      )
    `);
  });

  beforeEach(async () => {
    await pool.query(
      "TRUNCATE failure_test_effects, workflow_events, step_attempts, step_executions, workflow_executions, workflow_definitions CASCADE"
    );
  });

  afterAll(async () => {
    await pool.query("DROP TABLE IF EXISTS failure_test_effects");
    await pool.end();
  });

  function definition(run: WorkflowDefinition["steps"][number]["run"]): WorkflowDefinition {
    return { name: "failure-workflow", version: 1, steps: [{ name: "critical-step", run }] };
  }

  async function initializedEngine(
    workflow: WorkflowDefinition,
    options: EngineOptions = {}
  ): Promise<DurableEngine> {
    const engine = new DurableEngine(store, [workflow], options);
    await engine.initialize();
    return engine;
  }

  async function start(engine: DurableEngine) {
    return engine.start({ workflowName: "failure-workflow", input: { value: 1 } });
  }

  async function expireAndRecover(stepId: string): Promise<void> {
    await pool.query(
      "UPDATE step_executions SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1",
      [stepId]
    );
    expect(await store.recoverExpiredLeases(100)).toBe(1);
  }

  async function expectRunning(executionId: string) {
    const steps = await store.listSteps(executionId);
    expect(steps[0]?.status).toBe("RUNNING");
    return steps[0];
  }

  it("recovers when a worker dies after claim but before handler start", async () => {
    const crashing = await initializedEngine(definition(() => ({ ok: true })), {
      onExecutionBoundary: ({ boundary }) => {
        if (boundary === "AFTER_CLAIM") throw new SimulatedWorkerCrash(boundary);
      }
    });
    const execution = await start(crashing);
    await expect(crashing.executeNext(execution.id)).rejects.toBeInstanceOf(SimulatedWorkerCrash);
    const step = await expectRunning(execution.id);
    if (!step) throw new Error("Expected running step");

    await expireAndRecover(step.id);
    const replacement = await initializedEngine(definition(() => ({ recovered: true })));
    await replacement.executeNext(execution.id);
    expect((await replacement.getExecution(execution.id))?.status).toBe("COMPLETED");
    expect((await replacement.listSteps(execution.id))[0]?.attempt).toBe(2);
  });

  it("recovers when the worker dies during handler execution", async () => {
    const crashing = await initializedEngine(
      definition(() => {
        throw new SimulatedWorkerCrash("DURING_HANDLER");
      })
    );
    const execution = await start(crashing);
    await expect(crashing.executeNext(execution.id)).rejects.toBeInstanceOf(SimulatedWorkerCrash);
    const step = await expectRunning(execution.id);
    if (!step) throw new Error("Expected running step");

    await expireAndRecover(step.id);
    const replacement = await initializedEngine(definition(() => ({ recovered: true })));
    await replacement.executeNext(execution.id);
    expect((await replacement.getExecution(execution.id))?.status).toBe("COMPLETED");
  });

  it("documents duplicate external effects after effect but before acknowledgement", async () => {
    const crashing = await initializedEngine(
      definition(async (_input, context) => {
        await pool.query(
          "INSERT INTO failure_test_effects (id, step_execution_id) VALUES (gen_random_uuid(), $1)",
          [context.stepExecutionId]
        );
        throw new SimulatedWorkerCrash("AFTER_SIDE_EFFECT");
      })
    );
    const execution = await start(crashing);
    await expect(crashing.executeNext(execution.id)).rejects.toBeInstanceOf(SimulatedWorkerCrash);
    const step = await expectRunning(execution.id);
    if (!step) throw new Error("Expected running step");

    await expireAndRecover(step.id);
    const replacement = await initializedEngine(
      definition(async (_input, context): Promise<JsonValue> => {
        await pool.query(
          "INSERT INTO failure_test_effects (id, step_execution_id) VALUES (gen_random_uuid(), $1)",
          [context.stepExecutionId]
        );
        return { recovered: true };
      })
    );
    await replacement.executeNext(execution.id);

    const effects = await pool.query(
      "SELECT count(*)::integer AS count FROM failure_test_effects WHERE step_execution_id = $1",
      [step.id]
    );
    expect(effects.rows[0]?.count).toBe(2);
  });

  it("recovers when a worker dies after handler return but before result commit", async () => {
    const crashing = await initializedEngine(definition(() => ({ result: "not-committed" })), {
      onExecutionBoundary: ({ boundary }) => {
        if (boundary === "AFTER_HANDLER") throw new SimulatedWorkerCrash(boundary);
      }
    });
    const execution = await start(crashing);
    await expect(crashing.executeNext(execution.id)).rejects.toBeInstanceOf(SimulatedWorkerCrash);
    const step = await expectRunning(execution.id);
    expect(step?.output).toBeNull();
    if (!step) throw new Error("Expected running step");

    await expireAndRecover(step.id);
    const replacement = await initializedEngine(definition(() => ({ result: "committed" })));
    await replacement.executeNext(execution.id);
    expect((await replacement.getExecution(execution.id))?.output).toEqual({ result: "committed" });
  });

  it("does not recompute a result committed before the worker disappears", async () => {
    let firstStepRuns = 0;
    const twoSteps: WorkflowDefinition = {
      name: "failure-workflow",
      version: 1,
      steps: [
        { name: "first", run: () => ({ runs: ++firstStepRuns }) },
        { name: "second", run: (input) => input }
      ]
    };
    const crashing = await initializedEngine(twoSteps, {
      onExecutionBoundary: ({ boundary, stepName }) => {
        if (boundary === "AFTER_COMMIT" && stepName === "first") {
          throw new SimulatedWorkerCrash(boundary);
        }
      }
    });
    const execution = await start(crashing);
    await expect(crashing.executeNext(execution.id)).rejects.toBeInstanceOf(SimulatedWorkerCrash);

    const afterCrash = await crashing.listSteps(execution.id);
    expect(afterCrash.map((step) => step.status)).toEqual(["COMPLETED", "READY"]);
    expect(await store.recoverExpiredLeases(100)).toBe(0);

    const replacement = await initializedEngine(twoSteps);
    await replacement.executeNext(execution.id);
    expect(firstStepRuns).toBe(1);
    expect((await replacement.getExecution(execution.id))?.status).toBe("COMPLETED");
  });
});
