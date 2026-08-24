import { DurableEngine } from "@durable-engine/core";
import { approvalDemo } from "@durable-engine/examples";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { buildApi } from "../../apps/api/src/app.js";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;

describeWithDatabase("durable external events", () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 40 });
  let engine: DurableEngine;

  beforeAll(async () => {
    await migrate(pool);
  });

  beforeEach(async () => {
    await pool.query(
      `TRUNCATE external_events, workflow_events, step_effects, step_attempts,
       step_executions, workflow_executions, workflow_definitions CASCADE`
    );
    engine = new DurableEngine(new PostgresExecutionStore(pool), [approvalDemo]);
    await engine.initialize();
  });

  afterAll(async () => {
    await pool.end();
  });

  async function startAtApprovalWait(document = "quarterly-report") {
    const execution = await engine.start({ workflowName: "approval-demo", input: { document } });
    await engine.executeNext(execution.id);
    return execution;
  }

  it("parks without a running worker and resumes when approval arrives", async () => {
    const execution = await startAtApprovalWait();
    await engine.executeNext(execution.id);

    let steps = await engine.listSteps(execution.id);
    expect(steps.map((step) => step.status)).toEqual(["COMPLETED", "WAITING", "PENDING"]);
    expect(steps.some((step) => step.status === "RUNNING")).toBe(false);
    expect((await engine.getExecution(execution.id))?.status).toBe("WAITING");

    const event = await engine.publishEvent({
      workflowExecutionId: execution.id,
      eventName: "manager.approved",
      payload: { approvedBy: "Maya" },
      deduplicationKey: "approval-1"
    });
    expect(event.reused).toBe(false);
    expect(event.consumedByStepExecutionId).toBe(steps[1]?.id);

    steps = await engine.listSteps(execution.id);
    expect(steps.map((step) => step.status)).toEqual(["COMPLETED", "COMPLETED", "READY"]);
    expect((await engine.getExecution(execution.id))?.status).toBe("RUNNING");

    await engine.executeNext(execution.id);
    expect((await engine.getExecution(execution.id))?.output).toMatchObject({
      document: "quarterly-report",
      approvalStatus: "approved",
      approvedBy: "Maya",
      published: true
    });
    const replay = await engine.publishEvent({
      workflowExecutionId: execution.id,
      eventName: "manager.approved",
      payload: { approvedBy: "Maya" },
      deduplicationKey: "approval-1"
    });
    expect(replay).toMatchObject({ id: event.id, reused: true });
  });

  it("buffers an event that arrives before the workflow begins waiting", async () => {
    const execution = await startAtApprovalWait("early-event");
    const published = await engine.publishEvent({
      workflowExecutionId: execution.id,
      eventName: "manager.approved",
      payload: { approvedBy: "Arun" },
      deduplicationKey: "early-1"
    });
    expect(published.consumedByStepExecutionId).toBeNull();

    await engine.executeNext(execution.id);
    const steps = await engine.listSteps(execution.id);
    expect(steps.map((step) => step.status)).toEqual(["COMPLETED", "COMPLETED", "READY"]);
    expect(steps.some((step) => step.status === "WAITING")).toBe(false);

    const stored = await pool.query(
      "SELECT consumed_by_step_execution_id FROM external_events WHERE id = $1",
      [published.id]
    );
    expect(stored.rows[0]?.consumed_by_step_execution_id).toBe(steps[1]?.id);
  });

  it("does not lose wakeups when publish races with entering the wait", async () => {
    const executions = await Promise.all(
      Array.from({ length: 20 }, (_, index) => startAtApprovalWait(`race-${index}`))
    );

    await Promise.all(
      executions.flatMap((execution, index) => [
        engine.executeNext(execution.id),
        engine.publishEvent({
          workflowExecutionId: execution.id,
          eventName: "manager.approved",
          payload: { approvedBy: `manager-${index}` },
          deduplicationKey: `race-event-${index}`
        })
      ])
    );

    for (const execution of executions) {
      const steps = await engine.listSteps(execution.id);
      expect(steps.map((step) => step.status)).toEqual(["COMPLETED", "COMPLETED", "READY"]);
    }
    const counts = await pool.query(
      `SELECT count(*)::integer AS total,
              count(consumed_by_step_execution_id)::integer AS consumed
       FROM external_events`
    );
    expect(counts.rows[0]).toEqual({ total: 20, consumed: 20 });
  });

  it("deduplicates concurrent publishers and rejects a changed payload", async () => {
    const execution = await startAtApprovalWait("duplicates");
    await engine.executeNext(execution.id);
    const command = {
      workflowExecutionId: execution.id,
      eventName: "manager.approved",
      payload: { approvedBy: "Leena" },
      deduplicationKey: "same-delivery"
    } as const;

    const results = await Promise.all(
      Array.from({ length: 20 }, () => engine.publishEvent(command))
    );
    expect(new Set(results.map((event) => event.id)).size).toBe(1);
    expect(results.filter((event) => !event.reused)).toHaveLength(1);
    const count = await pool.query(
      "SELECT count(*)::integer AS count FROM external_events WHERE workflow_execution_id = $1",
      [execution.id]
    );
    expect(count.rows[0]?.count).toBe(1);

    await expect(
      engine.publishEvent({ ...command, payload: { approvedBy: "Someone else" } })
    ).rejects.toMatchObject({ code: "CONFLICT", statusCode: 409 });
  });

  it("publishes events through the HTTP API and validates delivery keys", async () => {
    const execution = await startAtApprovalWait("api-event");
    await engine.executeNext(execution.id);
    const app = buildApi(engine, { internalApiToken: "test-token-that-is-at-least-32-characters", logger: false });
    try {
      const invalid = await app.inject({
        method: "POST",
        url: `/v1/executions/${execution.id}/events/manager.approved`,
        payload: { payload: { approvedBy: "Nina" }, deduplicationKey: "" }
      });
      expect(invalid.statusCode).toBe(400);

      const created = await app.inject({
        method: "POST",
        url: `/v1/executions/${execution.id}/events/manager.approved`,
        payload: { payload: { approvedBy: "Nina" }, deduplicationKey: "http-delivery-1" }
      });
      expect(created.statusCode).toBe(201);
      expect(created.json()).toMatchObject({
        eventName: "manager.approved",
        deduplicationKey: "http-delivery-1",
        reused: false
      });

      const duplicate = await app.inject({
        method: "POST",
        url: `/v1/executions/${execution.id}/events/manager.approved`,
        payload: { payload: { approvedBy: "Nina" }, deduplicationKey: "http-delivery-1" }
      });
      expect(duplicate.statusCode).toBe(200);
      expect(duplicate.json()).toMatchObject({ reused: true });
    } finally {
      await app.close();
    }
  });
});
