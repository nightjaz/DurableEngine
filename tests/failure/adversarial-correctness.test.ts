import {
  DurableEngine,
  SimulatedWorkerCrash,
  type WorkflowDefinition
} from "@durable-engine/core";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { findInvariantViolations } from "./invariants.js";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;

describeWithDatabase("adversarial production-correctness scenarios", () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 40 });
  const store = new PostgresExecutionStore(pool);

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

  it("completes the V1 crash, recovery, timer, event, and restart journey", async () => {
    const workflow: WorkflowDefinition = {
      name: "v1-adversarial-journey",
      version: 1,
      steps: [
        { name: "step-a", run: () => ({ stage: "A" }) },
        {
          name: "step-b",
          run: (input, context) => {
            if (context.attempt === 1) {
              throw new SimulatedWorkerCrash("step B failed while its executor disappeared");
            }
            return { previous: input, recoveredAttempt: context.attempt };
          }
        },
        { name: "one-minute-sleep", run: (_input, context) => context.sleep("1m") },
        { name: "manager-approval", run: (_input, context) => context.waitForEvent("manager.approved") },
        { name: "publish", run: (input) => ({ published: true, state: input }) }
      ]
    };
    const restart = async () => {
      const engine = new DurableEngine(store, [workflow]);
      await engine.initialize();
      return engine;
    };

    let engine = await restart();
    const execution = await engine.start({
      workflowName: workflow.name,
      input: { document: "quarterly-report" },
      idempotencyKey: "v1-completion-demo"
    });

    await engine.executeNext(execution.id, { workerId: "step-a-worker" });
    engine = await restart();
    await expect(
      engine.executeNext(execution.id, { workerId: "disappearing-worker", leaseDurationMs: 1_000 })
    ).rejects.toBeInstanceOf(SimulatedWorkerCrash);

    const failedInFlight = (await engine.listSteps(execution.id))[1];
    expect(failedInFlight?.status).toBe("RUNNING");
    await pool.query(
      "UPDATE step_executions SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1",
      [failedInFlight?.id]
    );
    const recovered = await Promise.all([
      store.recoverExpiredLeases(100),
      store.recoverExpiredLeases(100)
    ]);
    expect(recovered.reduce((sum, count) => sum + count, 0)).toBe(1);

    engine = await restart();
    await engine.executeNext(execution.id, { workerId: "replacement-worker" });
    await engine.executeNext(execution.id, { workerId: "timer-worker" });
    const sleeping = (await engine.listSteps(execution.id))[2];
    expect(sleeping?.status).toBe("WAITING");
    expect(sleeping?.wakeAt?.getTime()).toBeGreaterThan(Date.now() + 55_000);

    engine = await restart();
    expect((await engine.executeNext(execution.id)).executed).toBe(false);
    if (!sleeping?.wakeAt) throw new Error("Expected the durable timer wake time");
    const wakeCutoff = new Date(sleeping.wakeAt.getTime() + 1);
    const woken = await Promise.all([
      engine.wakeDueTimers(100, wakeCutoff),
      engine.wakeDueTimers(100, wakeCutoff)
    ]);
    expect(woken.reduce((sum, count) => sum + count, 0)).toBe(1);

    engine = await restart();
    await engine.executeNext(execution.id, { workerId: "approval-waiter" });
    expect((await engine.getExecution(execution.id))?.status).toBe("WAITING");

    engine = await restart();
    const deliveries = await Promise.all([
      engine.publishEvent({
        workflowExecutionId: execution.id,
        eventName: "manager.approved",
        payload: { approvedBy: "Maya" },
        deduplicationKey: "manager-decision-1"
      }),
      engine.publishEvent({
        workflowExecutionId: execution.id,
        eventName: "manager.approved",
        payload: { approvedBy: "Maya" },
        deduplicationKey: "manager-decision-1"
      })
    ]);
    expect(deliveries.map((delivery) => delivery.reused).sort()).toEqual([false, true]);

    engine = await restart();
    await engine.executeNext(execution.id, { workerId: "publisher" });
    const completed = await engine.getExecution(execution.id);
    expect(completed?.status).toBe("COMPLETED");
    expect(completed?.output).toMatchObject({ published: true });

    const steps = await engine.listSteps(execution.id);
    expect(steps.map((step) => step.status)).toEqual([
      "COMPLETED", "COMPLETED", "COMPLETED", "COMPLETED", "COMPLETED"
    ]);
    expect(steps.map((step) => step.attempt)).toEqual([1, 2, 1, 1, 1]);

    const historyTypes: string[] = [];
    let cursor: string | null = null;
    do {
      const page = await engine.listHistory(execution.id, cursor, 3);
      historyTypes.push(...page.events.map((event) => event.eventType));
      cursor = page.nextCursor;
    } while (cursor !== null);
    expect(historyTypes.filter((type) => type === "STEP_LEASE_EXPIRED")).toHaveLength(1);
    expect(historyTypes.filter((type) => type === "STEP_TIMER_FIRED")).toHaveLength(1);
    expect(historyTypes.filter((type) => type === "EXTERNAL_EVENT_CONSUMED")).toHaveLength(1);
    expect(historyTypes.filter((type) => type === "WORKFLOW_COMPLETED")).toHaveLength(1);
    expect(await findInvariantViolations(pool, execution.id)).toEqual([]);
  });

  it("survives temporary PostgreSQL unavailability without losing claimed work", async () => {
    const workflow: WorkflowDefinition = {
      name: "database-outage-recovery",
      version: 1,
      steps: [{ name: "durable-task", run: () => ({ recovered: true }) }]
    };
    const isolatedPool = new Pool({ connectionString: databaseUrl, max: 2 });
    const isolatedStore = new PostgresExecutionStore(isolatedPool);
    const crashing = new DurableEngine(isolatedStore, [workflow], {
      onExecutionBoundary: ({ boundary }) => {
        if (boundary === "AFTER_CLAIM") throw new SimulatedWorkerCrash(boundary);
      }
    });
    await crashing.initialize();
    const execution = await crashing.start({ workflowName: workflow.name, input: null });
    await expect(crashing.executeNext(execution.id)).rejects.toBeInstanceOf(SimulatedWorkerCrash);

    await isolatedPool.end();
    await expect(crashing.getExecution(execution.id)).rejects.toThrow();

    await pool.query(
      "UPDATE step_executions SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE workflow_execution_id = $1",
      [execution.id]
    );
    expect(await store.recoverExpiredLeases(100)).toBe(1);
    const replacement = new DurableEngine(store, [workflow]);
    await replacement.initialize();
    await replacement.executeNext(execution.id);

    expect((await replacement.getExecution(execution.id))?.status).toBe("COMPLETED");
    expect(await findInvariantViolations(pool, execution.id)).toEqual([]);
  });
});
