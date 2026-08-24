import { DurableEngine, type WorkflowDefinition } from "@durable-engine/core";
import { timerDemo } from "@durable-engine/examples";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;

describeWithDatabase("durable timers", () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 30 });
  let now: Date;
  let store: PostgresExecutionStore;

  beforeAll(async () => {
    await migrate(pool);
  });

  beforeEach(async () => {
    await pool.query(
      `TRUNCATE workflow_events, step_effects, step_attempts, step_executions,
       workflow_executions, workflow_definitions CASCADE`
    );
    now = new Date("2030-02-01T12:00:00.000Z");
    store = new PostgresExecutionStore(pool, { timerClock: () => now });
  });

  afterAll(async () => {
    await pool.end();
  });

  async function timerEngine(definition: WorkflowDefinition = timerDemo) {
    const engine = new DurableEngine(store, [definition]);
    await engine.initialize();
    return engine;
  }

  it("persists a one-minute sleep and resumes after a complete engine restart", async () => {
    let engine = await timerEngine();
    const execution = await engine.start({
      workflowName: "timer-demo",
      input: { customerId: "customer-1" }
    });
    await engine.executeNext(execution.id);
    await engine.executeNext(execution.id);

    let steps = await engine.listSteps(execution.id);
    expect(steps.map((step) => step.status)).toEqual(["COMPLETED", "WAITING", "PENDING"]);
    expect(steps[1]?.wakeAt?.toISOString()).toBe("2030-02-01T12:01:00.000Z");
    expect(steps.some((step) => step.status === "RUNNING")).toBe(false);
    expect((await engine.getExecution(execution.id))?.status).toBe("WAITING");

    // New engine object: no in-memory timer or workflow cursor survives.
    engine = await timerEngine();
    expect(await engine.wakeDueTimers(100, new Date("2030-02-01T12:00:59.999Z"))).toBe(0);
    now = new Date("2030-02-01T12:01:00.000Z");
    expect(await engine.wakeDueTimers()).toBe(1);

    steps = await engine.listSteps(execution.id);
    expect(steps.map((step) => step.status)).toEqual(["COMPLETED", "COMPLETED", "READY"]);
    expect(steps[1]?.wakeAt).toBeNull();
    expect((await engine.getExecution(execution.id))?.status).toBe("RUNNING");

    await engine.executeNext(execution.id);
    const completed = await engine.getExecution(execution.id);
    expect(completed?.status).toBe("COMPLETED");
    expect(completed?.output).toMatchObject({ prepared: true, followedUp: true });

    const timerEvents = await pool.query(
      `SELECT event_type FROM workflow_events
       WHERE workflow_execution_id = $1 AND event_type LIKE '%TIMER%'
       ORDER BY id`,
      [execution.id]
    );
    expect(timerEvents.rows.map((row) => row.event_type)).toEqual([
      "STEP_TIMER_SCHEDULED",
      "STEP_TIMER_FIRED"
    ]);
  });

  it("wakes twenty timers exactly once across duplicate scheduler invocations", async () => {
    const engine = await timerEngine();
    const executions = await Promise.all(
      Array.from({ length: 20 }, (_, index) =>
        engine.start({ workflowName: "timer-demo", input: { index } })
      )
    );
    await Promise.all(executions.map((execution) => engine.executeNext(execution.id)));
    await Promise.all(executions.map((execution) => engine.executeNext(execution.id)));

    now = new Date("2030-02-01T12:01:00.000Z");
    const woken = await Promise.all(
      Array.from({ length: 10 }, () => engine.wakeDueTimers(3))
    );
    expect(woken.reduce((sum, count) => sum + count, 0)).toBe(20);
    expect(await engine.wakeDueTimers(100)).toBe(0);

    const statuses = await pool.query(
      "SELECT status, count(*)::integer AS count FROM step_executions GROUP BY status"
    );
    expect(statuses.rows).toEqual(expect.arrayContaining([
      { status: "COMPLETED", count: 40 },
      { status: "READY", count: 20 }
    ]));
    expect(statuses.rows.some((row) => row.status === "WAITING" || row.status === "RUNNING")).toBe(false);
    const fired = await pool.query(
      "SELECT count(*)::integer AS count FROM workflow_events WHERE event_type = 'STEP_TIMER_FIRED'"
    );
    expect(fired.rows[0]?.count).toBe(20);
  });

  it("completes a workflow directly when its final step is a timer", async () => {
    const terminalTimer: WorkflowDefinition = {
      name: "terminal-timer",
      version: 1,
      steps: [{ name: "sleep-last", run: (_input, context) => context.sleep("5s") }]
    };
    const engine = await timerEngine(terminalTimer);
    const execution = await engine.start({ workflowName: "terminal-timer", input: { final: true } });
    await engine.executeNext(execution.id);
    expect((await engine.getExecution(execution.id))?.status).toBe("WAITING");

    now = new Date("2030-02-01T12:00:05.000Z");
    expect(await engine.wakeDueTimers(100)).toBe(1);
    const completed = await engine.getExecution(execution.id);
    expect(completed?.status).toBe("COMPLETED");
    expect(completed?.output).toEqual({ final: true });
  });
});
