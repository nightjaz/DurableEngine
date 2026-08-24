import { DurableEngine } from "@durable-engine/core";
import { exampleWorkflows } from "@durable-engine/examples";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;

describeWithDatabase("concurrent leased task claiming", () => {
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

  async function startExecution(index: number) {
    return engine.start({
      workflowName: "document-pipeline",
      input: { document: `document ${index}` }
    });
  }

  it("assigns one READY step to only one of 20 competing workers", async () => {
    const execution = await startExecution(1);
    const claims = await Promise.all(
      Array.from({ length: 20 }, (_, index) =>
        store.claimNextStep({
          executionId: execution.id,
          workerId: `worker-${index}`,
          leaseDurationMs: 30_000
        })
      )
    );

    const winners = claims.filter((claim) => claim !== null);
    expect(winners).toHaveLength(1);
    expect(winners[0]?.status).toBe("RUNNING");

    const attempts = await pool.query(
      "SELECT * FROM step_attempts WHERE step_execution_id = $1",
      [winners[0]?.id]
    );
    expect(attempts.rowCount).toBe(1);
    expect(attempts.rows[0]?.lease_token).toBe(winners[0]?.leaseToken);
    expect(attempts.rows[0]?.status).toBe("RUNNING");
  });

  it("uses SKIP LOCKED so 20 workers claim 20 distinct ready jobs", async () => {
    await Promise.all(Array.from({ length: 20 }, (_, index) => startExecution(index)));
    const claims = await Promise.all(
      Array.from({ length: 20 }, (_, index) =>
        store.claimNextStep({ workerId: `pool-worker-${index}`, leaseDurationMs: 30_000 })
      )
    );

    expect(claims.every((claim) => claim !== null)).toBe(true);
    expect(new Set(claims.map((claim) => claim?.id)).size).toBe(20);
    expect(new Set(claims.map((claim) => claim?.leaseToken)).size).toBe(20);

    const ownership = await pool.query(
      `SELECT step_execution_id, count(*)::integer AS attempts,
              count(DISTINCT lease_token)::integer AS tokens
       FROM step_attempts GROUP BY step_execution_id`
    );
    expect(ownership.rowCount).toBe(20);
    expect(ownership.rows.every((row) => row.attempts === 1 && row.tokens === 1)).toBe(true);
  });

  it("fences a dead worker and allows a new owner after lease recovery", async () => {
    const execution = await startExecution(1);
    const first = await store.claimNextStep({
      executionId: execution.id,
      workerId: "worker-that-dies",
      leaseDurationMs: 30_000
    });
    expect(first).not.toBeNull();
    if (!first) throw new Error("Expected first claim");

    // Move only this test lease into the past without waiting in real time.
    await pool.query(
      "UPDATE step_executions SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = $1",
      [first.id]
    );
    expect(await store.recoverExpiredLeases(100)).toBe(1);

    const second = await store.claimNextStep({
      executionId: execution.id,
      workerId: "replacement-worker",
      leaseDurationMs: 30_000
    });
    expect(second).not.toBeNull();
    if (!second) throw new Error("Expected replacement claim");
    expect(second.id).toBe(first.id);
    expect(second.attempt).toBe(2);
    expect(second.leaseToken).not.toBe(first.leaseToken);

    await expect(
      store.completeStep(first.id, first.leaseToken, { stale: true })
    ).rejects.toMatchObject({ code: "CONFLICT" });

    await store.completeStep(second.id, second.leaseToken, { recovered: true });
    const attempts = await pool.query(
      "SELECT attempt, status FROM step_attempts WHERE step_execution_id = $1 ORDER BY attempt",
      [first.id]
    );
    expect(attempts.rows).toEqual([
      { attempt: 1, status: "ABANDONED" },
      { attempt: 2, status: "SUCCEEDED" }
    ]);
  });

  it("rejects completion by a worker that does not own the lease token", async () => {
    const execution = await startExecution(1);
    const claim = await store.claimNextStep({
      executionId: execution.id,
      workerId: "rightful-worker",
      leaseDurationMs: 30_000
    });
    if (!claim) throw new Error("Expected claim");

    await expect(
      store.completeStep(claim.id, "00000000-0000-0000-0000-000000000000", null)
    ).rejects.toMatchObject({ code: "CONFLICT" });
    expect(await store.heartbeatStep(claim.id, claim.leaseToken, 30_000)).toBe(true);
  });
});
