import { DurableEngine, SimulatedWorkerCrash } from "@durable-engine/core";
import { exampleWorkflows, paymentDemo } from "@durable-engine/examples";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { buildApi } from "../../apps/api/src/app.js";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;

describeWithDatabase("database-enforced idempotency", () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 30 });
  const store = new PostgresExecutionStore(pool);

  beforeAll(async () => {
    await migrate(pool);
  });

  beforeEach(async () => {
    await pool.query(
      `TRUNCATE workflow_events, step_effects, step_attempts, step_executions,
       workflow_executions, workflow_definitions CASCADE`
    );
  });

  afterAll(async () => {
    await pool.end();
  });

  async function engineWithExamples() {
    const engine = new DurableEngine(store, exampleWorkflows);
    await engine.initialize();
    return engine;
  }

  it("returns one workflow execution for concurrent duplicate HTTP requests", async () => {
    const engine = await engineWithExamples();
    const token = "test-idempotency-token-that-is-long-enough";
    const app = buildApi(engine, { internalApiToken: token, logger: false });
    try {
      const responses = await Promise.all(
        Array.from({ length: 20 }, () =>
          app.inject({
            method: "POST",
            url: "/v1/workflows/payment-demo/executions",
            headers: { "idempotency-key": "checkout-request-42" },
            payload: { input: { customerId: "customer-1", amount: 2500, currency: "USD" } }
          })
        )
      );
      expect(responses.every((response) => response.statusCode === 201)).toBe(true);
      expect(new Set(responses.map((response) => response.json().id)).size).toBe(1);

      const conflict = await app.inject({
        method: "POST",
        url: "/v1/workflows/payment-demo/executions",
        headers: { "idempotency-key": "checkout-request-42" },
        payload: { input: { customerId: "customer-1", amount: 9999, currency: "USD" } }
      });
      expect(conflict.statusCode).toBe(409);

      const mismatchedSources = await app.inject({
        method: "POST",
        url: "/v1/workflows/payment-demo/executions",
        headers: { "idempotency-key": "header-key" },
        payload: { input: null, idempotencyKey: "body-key" }
      });
      expect(mismatchedSources.statusCode).toBe(400);
    } finally {
      await app.close();
    }
  });

  it("records one logical payment when execution repeats after effect commit", async () => {
    const crashing = new DurableEngine(store, [paymentDemo], {
      onExecutionBoundary: ({ boundary }) => {
        if (boundary === "AFTER_HANDLER") throw new SimulatedWorkerCrash("AFTER_PAYMENT_EFFECT");
      }
    });
    await crashing.initialize();
    const execution = await crashing.start({
      workflowName: "payment-demo",
      input: { customerId: "customer-7", amount: 4200, currency: "USD" }
    });

    await expect(crashing.executeNext(execution.id)).rejects.toBeInstanceOf(SimulatedWorkerCrash);
    const [running] = await crashing.listSteps(execution.id);
    expect(running?.status).toBe("RUNNING");
    expect(running?.idempotencyKey).toBe(`${execution.id}:charge-payment`);
    const firstEffect = await pool.query("SELECT * FROM step_effects WHERE step_execution_id = $1", [running?.id]);
    expect(firstEffect.rowCount).toBe(1);

    await pool.query(
      "UPDATE step_executions SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1",
      [running?.id]
    );
    expect(await store.recoverExpiredLeases(100)).toBe(1);

    const replacement = await engineWithExamples();
    await replacement.executeNext(execution.id);
    const completed = await replacement.getExecution(execution.id);
    expect(completed?.status).toBe("COMPLETED");
    expect(completed?.output).toMatchObject({ paymentId: firstEffect.rows[0]?.id });

    const effects = await pool.query("SELECT * FROM step_effects WHERE step_execution_id = $1", [running?.id]);
    expect(effects.rowCount).toBe(1);
    expect(effects.rows[0]?.idempotency_key).toBe(`${running?.id}:payment-charge`);
    const history = await pool.query(
      "SELECT count(*)::integer AS count FROM workflow_events WHERE event_type = 'STEP_EFFECT_RECORDED'",
    );
    expect(history.rows[0]?.count).toBe(1);
    expect((await replacement.listSteps(execution.id))[0]?.attempt).toBe(2);
  });

  it("deduplicates concurrent effect writes and rejects key reuse with different input", async () => {
    const engine = await engineWithExamples();
    const execution = await engine.start({
      workflowName: "payment-demo",
      input: { customerId: "customer-9", amount: 1000 }
    });
    const claim = await store.claimNextStep({
      executionId: execution.id,
      workerId: "effect-worker",
      leaseDurationMs: 30_000
    });
    if (!claim) throw new Error("Expected payment step claim");

    const payload = { customerId: "customer-9", amount: 1000, currency: "USD" } as const;
    const results = await Promise.all(
      Array.from({ length: 20 }, () =>
        store.recordStepEffect(claim.id, claim.leaseToken, "payment-charge", payload)
      )
    );
    expect(new Set(results.map((result) => result.id)).size).toBe(1);
    expect(results.filter((result) => !result.reused)).toHaveLength(1);
    expect(results.filter((result) => result.reused)).toHaveLength(19);

    await expect(
      store.recordStepEffect(claim.id, claim.leaseToken, "payment-charge", {
        customerId: "customer-9",
        amount: 2000,
        currency: "USD"
      })
    ).rejects.toMatchObject({ code: "CONFLICT" });
  });

  it("rejects effect writes from a stale lease owner", async () => {
    const engine = await engineWithExamples();
    const execution = await engine.start({
      workflowName: "payment-demo",
      input: { customerId: "customer-10", amount: 1000 }
    });
    const first = await store.claimNextStep({
      executionId: execution.id,
      workerId: "old-worker",
      leaseDurationMs: 30_000
    });
    if (!first) throw new Error("Expected first claim");
    await pool.query(
      "UPDATE step_executions SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1",
      [first.id]
    );
    await store.recoverExpiredLeases(100);
    const second = await store.claimNextStep({
      executionId: execution.id,
      workerId: "new-worker",
      leaseDurationMs: 30_000
    });
    if (!second) throw new Error("Expected replacement claim");

    await expect(
      store.recordStepEffect(first.id, first.leaseToken, "payment-charge", { amount: 1000 })
    ).rejects.toMatchObject({ code: "CONFLICT" });
    expect(
      (await store.recordStepEffect(second.id, second.leaseToken, "payment-charge", { amount: 1000 })).reused
    ).toBe(false);
  });
});
