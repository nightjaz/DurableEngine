import { DurableEngine } from "@durable-engine/core";
import { exampleWorkflows } from "@durable-engine/examples";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { buildApi } from "../../apps/api/src/app.js";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;

describeWithDatabase("stateless recovery invocation", () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 30 });
  const store = new PostgresExecutionStore(pool);
  const engine = new DurableEngine(store, exampleWorkflows);

  beforeAll(async () => {
    await migrate(pool);
  });

  beforeEach(async () => {
    await pool.query(
      "TRUNCATE workflow_events, step_attempts, step_executions, workflow_executions, workflow_definitions CASCADE"
    );
    await engine.initialize();
  });

  afterAll(async () => {
    await pool.end();
  });

  async function createExpiredClaims(count: number): Promise<void> {
    await Promise.all(
      Array.from({ length: count }, (_, index) =>
        engine.start({ workflowName: "document-pipeline", input: { document: `recovery ${index}` } })
      )
    );
    await Promise.all(
      Array.from({ length: count }, (_, index) =>
        store.claimNextStep({ workerId: `dead-${index}`, leaseDurationMs: 30_000 })
      )
    );
    await pool.query(
      "UPDATE step_executions SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE status = 'RUNNING'"
    );
  }

  it("recovers every expired task exactly once across overlapping invocations", async () => {
    await createExpiredClaims(20);
    const recovered = await Promise.all(
      Array.from({ length: 10 }, () => store.recoverExpiredLeases(3))
    );
    expect(recovered.reduce((sum, count) => sum + count, 0)).toBe(20);
    expect(await store.recoverExpiredLeases(100)).toBe(0);

    const steps = await pool.query(
      "SELECT status, count(*)::integer AS count FROM step_executions GROUP BY status"
    );
    expect(steps.rows).toEqual(expect.arrayContaining([
      { status: "READY", count: 20 },
      { status: "PENDING", count: 40 }
    ]));
    expect(steps.rows.some((row) => row.status === "RUNNING")).toBe(false);
    const attempts = await pool.query(
      "SELECT status, count(*)::integer AS count FROM step_attempts GROUP BY status"
    );
    expect(attempts.rows).toEqual([{ status: "ABANDONED", count: 20 }]);
    const events = await pool.query(
      "SELECT count(*)::integer AS count FROM workflow_events WHERE event_type = 'STEP_LEASE_EXPIRED'"
    );
    expect(events.rows[0]?.count).toBe(20);
  });

  it("requires authentication for the scheduled recovery endpoint", async () => {
    await createExpiredClaims(1);
    const token = "test-recovery-secret-that-is-long-enough";
    const app = buildApi(engine, { internalApiToken: token, logger: false });
    try {
      const missing = await app.inject({ method: "POST", url: "/internal/recovery/leases", payload: {} });
      expect(missing.statusCode).toBe(401);

      const wrong = await app.inject({
        method: "POST",
        url: "/internal/recovery/leases",
        headers: { authorization: "Bearer wrong" },
        payload: {}
      });
      expect(wrong.statusCode).toBe(401);

      const valid = await app.inject({
        method: "POST",
        url: "/internal/recovery/leases",
        headers: { authorization: `Bearer ${token}` },
        payload: { limit: 10 }
      });
      expect(valid.statusCode).toBe(200);
      expect(valid.json()).toMatchObject({ recovered: 1 });
      expect(valid.json().invocationId).toBeTypeOf("string");
    } finally {
      await app.close();
    }
  });
});
