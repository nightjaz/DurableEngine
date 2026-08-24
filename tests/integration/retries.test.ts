import { DurableEngine, type RetryPolicy, type WorkflowDefinition } from "@durable-engine/core";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { buildApi } from "../../apps/api/src/app.js";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;

class NamedTestError extends Error {
  constructor(name: string, message: string) {
    super(message);
    this.name = name;
  }
}

describeWithDatabase("persisted retry scheduling", () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 30 });
  let now: Date;
  let store: PostgresExecutionStore;

  const retryPolicy: RetryPolicy = {
    maxAttempts: 3,
    initialDelayMs: 2_000,
    multiplier: 2,
    maxDelayMs: 10_000,
    retryableErrorNames: ["TransientError"]
  };

  beforeAll(async () => {
    await migrate(pool);
  });

  beforeEach(async () => {
    await pool.query(
      `TRUNCATE workflow_events, step_attempts, step_executions,
       workflow_executions, workflow_definitions CASCADE`
    );
    now = new Date("2030-01-01T00:00:00.000Z");
    store = new PostgresExecutionStore(pool, { retryClock: () => now });
  });

  afterAll(async () => {
    await pool.end();
  });

  function retryWorkflow(
    run: WorkflowDefinition["steps"][number]["run"],
    policy: RetryPolicy = retryPolicy
  ): WorkflowDefinition {
    return {
      name: "retry-workflow",
      version: 1,
      steps: [{ name: "unstable-step", run, retryPolicy: policy }]
    };
  }

  async function initializedEngine(definition: WorkflowDefinition): Promise<DurableEngine> {
    const engine = new DurableEngine(store, [definition]);
    await engine.initialize();
    return engine;
  }

  it("persists 2s then 4s exponential backoff and succeeds on attempt 3", async () => {
    let runs = 0;
    const engine = await initializedEngine(
      retryWorkflow(() => {
        runs += 1;
        if (runs < 3) throw new NamedTestError("TransientError", `failure ${runs}`);
        return { runs };
      })
    );
    const execution = await engine.start({ workflowName: "retry-workflow", input: null });

    await engine.executeNext(execution.id);
    let step = (await engine.listSteps(execution.id))[0];
    expect(step?.status).toBe("RETRY_SCHEDULED");
    expect(step?.attempt).toBe(1);
    expect(step?.nextAttemptAt?.toISOString()).toBe("2030-01-01T00:00:02.000Z");
    expect((await engine.getExecution(execution.id))?.status).toBe("RUNNING");

    expect(await engine.promoteDueRetries(100, new Date("2030-01-01T00:00:01.999Z"))).toBe(0);
    now = new Date("2030-01-01T00:00:02.000Z");
    expect(await engine.promoteDueRetries(100)).toBe(1);
    await engine.executeNext(execution.id);

    step = (await engine.listSteps(execution.id))[0];
    expect(step?.status).toBe("RETRY_SCHEDULED");
    expect(step?.attempt).toBe(2);
    expect(step?.nextAttemptAt?.toISOString()).toBe("2030-01-01T00:00:06.000Z");

    now = new Date("2030-01-01T00:00:06.000Z");
    expect(await engine.promoteDueRetries(100)).toBe(1);
    await engine.executeNext(execution.id);

    step = (await engine.listSteps(execution.id))[0];
    expect(step?.status).toBe("COMPLETED");
    expect(step?.attempt).toBe(3);
    expect((await engine.getExecution(execution.id))?.output).toEqual({ runs: 3 });

    const attempts = await pool.query(
      "SELECT attempt, status FROM step_attempts WHERE step_execution_id = $1 ORDER BY attempt",
      [step?.id]
    );
    expect(attempts.rows).toEqual([
      { attempt: 1, status: "FAILED" },
      { attempt: 2, status: "FAILED" },
      { attempt: 3, status: "SUCCEEDED" }
    ]);
  });

  it("fails immediately when the error name is not retryable", async () => {
    const engine = await initializedEngine(
      retryWorkflow(() => {
        throw new NamedTestError("PermanentError", "do not retry");
      })
    );
    const execution = await engine.start({ workflowName: "retry-workflow", input: null });
    await engine.executeNext(execution.id);

    const step = (await engine.listSteps(execution.id))[0];
    expect(step?.status).toBe("FAILED");
    expect(step?.attempt).toBe(1);
    expect(step?.nextAttemptAt).toBeNull();
    expect((await engine.getExecution(execution.id))?.status).toBe("FAILED");
  });

  it("marks the workflow FAILED when maximum attempts are exhausted", async () => {
    const engine = await initializedEngine(
      retryWorkflow(() => {
        throw new NamedTestError("TransientError", "still failing");
      })
    );
    const execution = await engine.start({ workflowName: "retry-workflow", input: null });

    for (let expectedAttempt = 1; expectedAttempt <= 3; expectedAttempt += 1) {
      await engine.executeNext(execution.id);
      const step = (await engine.listSteps(execution.id))[0];
      expect(step?.attempt).toBe(expectedAttempt);
      if (expectedAttempt < 3) {
        expect(step?.status).toBe("RETRY_SCHEDULED");
        now = step?.nextAttemptAt ?? now;
        expect(await engine.promoteDueRetries(100)).toBe(1);
      }
    }

    expect((await engine.listSteps(execution.id))[0]?.status).toBe("FAILED");
    expect((await engine.getExecution(execution.id))?.status).toBe("FAILED");
    expect(await engine.promoteDueRetries(100)).toBe(0);
  });

  it("promotes each due retry once across concurrent scheduler invocations", async () => {
    const engine = await initializedEngine(
      retryWorkflow(() => {
        throw new NamedTestError("TransientError", "retry later");
      })
    );
    const executions = await Promise.all(
      Array.from({ length: 20 }, () =>
        engine.start({ workflowName: "retry-workflow", input: null })
      )
    );
    await Promise.all(executions.map((execution) => engine.executeNext(execution.id)));
    now = new Date("2030-01-01T00:00:02.000Z");

    const promoted = await Promise.all(
      Array.from({ length: 10 }, () => engine.promoteDueRetries(3))
    );
    expect(promoted.reduce((sum, count) => sum + count, 0)).toBe(20);
    expect(await engine.promoteDueRetries(100)).toBe(0);

    const statuses = await pool.query(
      "SELECT status, count(*)::integer AS count FROM step_executions GROUP BY status"
    );
    expect(statuses.rows).toEqual([{ status: "READY", count: 20 }]);
    const readyEvents = await pool.query(
      `SELECT count(*)::integer AS count FROM workflow_events
       WHERE event_type = 'STEP_READY' AND payload ? 'retryAfterAttempt'`
    );
    expect(readyEvents.rows[0]?.count).toBe(20);
  });

  it("exposes retry promotion through the authenticated scheduler endpoint", async () => {
    const engine = await initializedEngine(
      retryWorkflow(() => {
        throw new NamedTestError("TransientError", "retry through scheduler");
      })
    );
    const execution = await engine.start({ workflowName: "retry-workflow", input: null });
    await engine.executeNext(execution.id);
    now = new Date("2030-01-01T00:00:02.000Z");

    const token = "test-scheduler-secret-that-is-long-enough";
    const app = buildApi(engine, { internalApiToken: token, logger: false });
    try {
      const unauthorized = await app.inject({
        method: "POST",
        url: "/internal/scheduler/retries",
        payload: { limit: 10 }
      });
      expect(unauthorized.statusCode).toBe(401);

      const response = await app.inject({
        method: "POST",
        url: "/internal/scheduler/retries",
        headers: { authorization: `Bearer ${token}` },
        payload: { limit: 10 }
      });
      expect(response.statusCode).toBe(200);
      expect(response.json()).toMatchObject({ promoted: 1 });
      expect((await engine.listSteps(execution.id))[0]?.status).toBe("READY");
    } finally {
      await app.close();
    }
  });

  it("rejects retry-policy changes without a new workflow version", async () => {
    await initializedEngine(retryWorkflow(() => null));
    const changed = retryWorkflow(() => null, { ...retryPolicy, maxAttempts: 4 });
    const engine = new DurableEngine(store, [changed]);
    await expect(engine.initialize()).rejects.toMatchObject({ code: "CONFLICT" });
  });
});
