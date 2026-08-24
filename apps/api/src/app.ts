import { timingSafeEqual } from "node:crypto";
import { readFile } from "node:fs/promises";
import {
  DispatchCoordinator,
  DurableEngineError,
  type DurableEngine,
  type ExecutionAdapter,
  type JsonValue
} from "@durable-engine/core";
import Fastify, { type FastifyReply, type FastifyRequest } from "fastify";

const dashboardRoot = new URL("../../dashboard/public/", import.meta.url);

interface StartBody {
  input?: JsonValue;
  version?: number;
  idempotencyKey?: string;
}

interface RunNextBody {
  workerId?: string;
  leaseDurationMs?: number;
}

interface PublishEventBody {
  payload?: JsonValue;
  deduplicationKey?: string;
}

interface RecoveryBody {
  limit?: number;
}

interface SchedulerBody {
  limit?: number;
}

interface HistoryQuery {
  after?: string;
  limit?: string | number;
}

interface DashboardListQuery {
  limit?: string | number;
  status?: string;
  workflowName?: string;
}

export interface ApiOptions {
  internalApiToken: string;
  logger?: boolean;
  executionAdapter?: ExecutionAdapter;
  dashboardPublicOrigin?: string;
}

export function buildApi(engine: DurableEngine, options: ApiOptions) {
  if (options.internalApiToken.length < 32) {
    throw new Error("internalApiToken must contain at least 32 characters");
  }
  const app = Fastify({ logger: options.logger ?? true });
  const dashboardOrigin = new URL(options.dashboardPublicOrigin ?? "http://127.0.0.1:3000");
  if (!["http:", "https:"].includes(dashboardOrigin.protocol) || dashboardOrigin.username || dashboardOrigin.password) {
    throw new Error("dashboardPublicOrigin must be an HTTP(S) origin without credentials");
  }
  const trustedDashboardOrigin = dashboardOrigin.origin;
  const dispatcher = options.executionAdapter
    ? new DispatchCoordinator(engine, options.executionAdapter)
    : null;

  const dispatchOneSafely = async (workflowExecutionId: string) => {
    if (!options.executionAdapter) return false;
    try {
      await options.executionAdapter.dispatch({ workflowExecutionId });
      return true;
    } catch (error) {
      app.log.warn({ error, workflowExecutionId }, "Execution dispatch failed; READY state remains durable");
      return false;
    }
  };

  const authorizeInternal = async (request: FastifyRequest, reply: FastifyReply) => {
    const supplied = Buffer.from(request.headers.authorization ?? "");
    const expected = Buffer.from(`Bearer ${options.internalApiToken}`);
    if (supplied.length !== expected.length || !timingSafeEqual(supplied, expected)) {
      return reply.status(401).send({ error: "UNAUTHORIZED", message: "Valid internal bearer token required" });
    }
  };

  const secureDashboardAsset = (reply: FastifyReply) => reply
    .header("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'")
    .header("Referrer-Policy", "no-referrer")
    .header("X-Content-Type-Options", "nosniff");

  app.setErrorHandler((error, _request, reply) => {
    if (error instanceof DurableEngineError) {
      return reply.status(error.statusCode).send({ error: error.code, message: error.message });
    }
    app.log.error(error);
    return reply.status(500).send({ error: "INTERNAL_ERROR", message: "Internal server error" });
  });

  app.get("/health", async () => ({ status: "ok" }));

  app.get("/dashboard", async (_request, reply) => {
    const content = (await readFile(new URL("index.html", dashboardRoot), "utf8"))
      .replaceAll("__DASHBOARD_ORIGIN__", trustedDashboardOrigin);
    return secureDashboardAsset(reply).type("text/html; charset=utf-8").send(content);
  });

  app.get("/dashboard/styles.css", async (_request, reply) => {
    const content = await readFile(new URL("styles.css", dashboardRoot), "utf8");
    return secureDashboardAsset(reply).type("text/css; charset=utf-8").send(content);
  });

  app.get("/dashboard/app.js", async (_request, reply) => {
    const content = await readFile(new URL("app.js", dashboardRoot), "utf8");
    return secureDashboardAsset(reply)
      .type("text/javascript; charset=utf-8")
      .send(content);
  });

  app.get("/dashboard/og.png", async (_request, reply) => {
    const content = await readFile(new URL("og.png", dashboardRoot));
    return secureDashboardAsset(reply).type("image/png").send(content);
  });

  app.post<{
    Params: { name: string };
    Body: StartBody;
    Headers: { "idempotency-key"?: string };
  }>(
    "/v1/workflows/:name/executions",
    async (request, reply) => {
      const body = request.body ?? {};
      const headerIdempotencyKey = request.headers["idempotency-key"];
      if (!("input" in body)) {
        return reply.status(400).send({ error: "INVALID_REQUEST", message: "input is required" });
      }
      if (body.version !== undefined && (!Number.isInteger(body.version) || body.version < 1)) {
        return reply.status(400).send({ error: "INVALID_REQUEST", message: "version must be a positive integer" });
      }
      if (
        body.idempotencyKey !== undefined &&
        headerIdempotencyKey !== undefined &&
        body.idempotencyKey !== headerIdempotencyKey
      ) {
        return reply.status(400).send({
          error: "INVALID_REQUEST",
          message: "Body and Idempotency-Key header must match when both are supplied"
        });
      }
      const idempotencyKey = body.idempotencyKey ?? headerIdempotencyKey;
      if (idempotencyKey !== undefined && (!idempotencyKey.trim() || idempotencyKey.length > 256)) {
        return reply.status(400).send({
          error: "INVALID_REQUEST",
          message: "idempotencyKey must contain between 1 and 256 characters"
        });
      }
      const execution = await engine.start({
        workflowName: request.params.name,
        input: body.input as JsonValue,
        ...(body.version === undefined ? {} : { version: body.version }),
        ...(idempotencyKey === undefined ? {} : { idempotencyKey })
      });
      await dispatchOneSafely(execution.id);
      return reply.status(201).send(execution);
    }
  );

  app.get<{ Params: { executionId: string } }>(
    "/v1/executions/:executionId",
    async (request, reply) => {
      const execution = await engine.getExecution(request.params.executionId);
      if (!execution) {
        return reply.status(404).send({ error: "NOT_FOUND", message: "Execution does not exist" });
      }
      return execution;
    }
  );

  app.get<{ Params: { executionId: string }; Querystring: HistoryQuery }>(
    "/v1/executions/:executionId/history",
    async (request, reply) => {
      const after = request.query.after ?? null;
      const limit = request.query.limit === undefined ? 100 : Number(request.query.limit);
      if (after !== null && !/^\d+$/.test(after)) {
        return reply.status(400).send({
          error: "INVALID_REQUEST",
          message: "after must be a non-negative event id"
        });
      }
      if (!Number.isInteger(limit) || limit < 1 || limit > 200) {
        return reply.status(400).send({
          error: "INVALID_REQUEST",
          message: "limit must be an integer between 1 and 200"
        });
      }
      return engine.listHistory(request.params.executionId, after, limit);
    }
  );

  app.post<{
    Params: { executionId: string; eventName: string };
    Body: PublishEventBody;
  }>(
    "/v1/executions/:executionId/events/:eventName",
    async (request, reply) => {
      const body = request.body ?? {};
      if (!("payload" in body)) {
        return reply.status(400).send({ error: "INVALID_REQUEST", message: "payload is required" });
      }
      if (
        typeof body.deduplicationKey !== "string" ||
        !body.deduplicationKey.trim() ||
        body.deduplicationKey.length > 256
      ) {
        return reply.status(400).send({
          error: "INVALID_REQUEST",
          message: "deduplicationKey must contain between 1 and 256 characters"
        });
      }
      if (!request.params.eventName.trim() || request.params.eventName.length > 128) {
        return reply.status(400).send({
          error: "INVALID_REQUEST",
          message: "eventName must contain between 1 and 128 characters"
        });
      }
      const event = await engine.publishEvent({
        workflowExecutionId: request.params.executionId,
        eventName: request.params.eventName,
        payload: body.payload as JsonValue,
        deduplicationKey: body.deduplicationKey
      });
      const execution = await engine.getExecution(request.params.executionId);
      if (execution?.status === "RUNNING") {
        await dispatchOneSafely(execution.id);
      }
      return reply.status(event.reused ? 200 : 201).send(event);
    }
  );

  app.get<{ Params: { executionId: string } }>(
    "/v1/executions/:executionId/steps",
    async (request, reply) => {
      const execution = await engine.getExecution(request.params.executionId);
      if (!execution) {
        return reply.status(404).send({ error: "NOT_FOUND", message: "Execution does not exist" });
      }
      return { steps: await engine.listSteps(request.params.executionId) };
    }
  );

  app.post<{ Params: { executionId: string }; Body: RunNextBody }>(
    "/v1/executions/:executionId/run-next",
    async (request, reply) => {
      const body = request.body ?? {};
      if (body.workerId !== undefined && !body.workerId.trim()) {
        return reply.status(400).send({ error: "INVALID_REQUEST", message: "workerId cannot be empty" });
      }
      if (
        body.leaseDurationMs !== undefined &&
        (!Number.isInteger(body.leaseDurationMs) || body.leaseDurationMs < 1_000 || body.leaseDurationMs > 900_000)
      ) {
        return reply.status(400).send({
          error: "INVALID_REQUEST",
          message: "leaseDurationMs must be an integer between 1000 and 900000"
        });
      }
      return engine.executeNext(request.params.executionId, {
        ...(body.workerId === undefined ? {} : { workerId: body.workerId }),
        ...(body.leaseDurationMs === undefined ? {} : { leaseDurationMs: body.leaseDurationMs })
      });
    }
  );

  app.post<{ Params: { executionId: string }; Body: RunNextBody }>(
    "/internal/executions/:executionId/run-next",
    { preHandler: authorizeInternal },
    async (request, reply) => {
      const body = request.body ?? {};
      if (body.workerId !== undefined && !body.workerId.trim()) {
        return reply.status(400).send({ error: "INVALID_REQUEST", message: "workerId cannot be empty" });
      }
      if (
        body.leaseDurationMs !== undefined &&
        (!Number.isInteger(body.leaseDurationMs) || body.leaseDurationMs < 1_000 || body.leaseDurationMs > 900_000)
      ) {
        return reply.status(400).send({
          error: "INVALID_REQUEST",
          message: "leaseDurationMs must be an integer between 1000 and 900000"
        });
      }
      return engine.executeNext(request.params.executionId, {
        ...(body.workerId === undefined ? {} : { workerId: body.workerId }),
        ...(body.leaseDurationMs === undefined ? {} : { leaseDurationMs: body.leaseDurationMs })
      });
    }
  );

  app.post<{ Body: SchedulerBody }>(
    "/internal/dispatch/ready",
    { preHandler: authorizeInternal },
    async (request, reply) => {
      if (!dispatcher) {
        return reply.status(503).send({
          error: "DISPATCH_UNAVAILABLE",
          message: "No execution adapter is configured"
        });
      }
      const limit = request.body?.limit ?? 100;
      if (!Number.isInteger(limit) || limit < 1 || limit > 1_000) {
        return reply.status(400).send({
          error: "INVALID_REQUEST",
          message: "limit must be an integer between 1 and 1000"
        });
      }
      return { invocationId: request.id, ...(await dispatcher.dispatchReady(limit)) };
    }
  );

  app.post<{ Body: RecoveryBody }>(
    "/internal/recovery/leases",
    { preHandler: authorizeInternal },
    async (request, reply) => {
      const limit = request.body?.limit ?? 100;
      if (!Number.isInteger(limit) || limit < 1 || limit > 1_000) {
        return reply.status(400).send({
          error: "INVALID_REQUEST",
          message: "limit must be an integer between 1 and 1000"
        });
      }
      return {
        invocationId: request.id,
        recovered: await engine.recoverExpiredLeases(limit)
      };
    }
  );

  app.post<{ Body: SchedulerBody }>(
    "/internal/scheduler/retries",
    { preHandler: authorizeInternal },
    async (request, reply) => {
      const limit = request.body?.limit ?? 100;
      if (!Number.isInteger(limit) || limit < 1 || limit > 1_000) {
        return reply.status(400).send({
          error: "INVALID_REQUEST",
          message: "limit must be an integer between 1 and 1000"
        });
      }
      return {
        invocationId: request.id,
        promoted: await engine.promoteDueRetries(limit)
      };
    }
  );

  app.post<{ Body: SchedulerBody }>(
    "/internal/scheduler/timers",
    { preHandler: authorizeInternal },
    async (request, reply) => {
      const limit = request.body?.limit ?? 100;
      if (!Number.isInteger(limit) || limit < 1 || limit > 1_000) {
        return reply.status(400).send({
          error: "INVALID_REQUEST",
          message: "limit must be an integer between 1 and 1000"
        });
      }
      return {
        invocationId: request.id,
        woken: await engine.wakeDueTimers(limit)
      };
    }
  );

  app.get(
    "/internal/metrics",
    { preHandler: authorizeInternal },
    async () => engine.getObservabilitySnapshot()
  );

  app.get<{ Querystring: DashboardListQuery }>(
    "/internal/dashboard/workflows",
    { preHandler: authorizeInternal },
    async (request, reply) => {
      const limit = request.query.limit === undefined ? 100 : Number(request.query.limit);
      if (!Number.isInteger(limit) || limit < 1 || limit > 200) {
        return reply.status(400).send({ error: "INVALID_REQUEST", message: "limit must be an integer between 1 and 200" });
      }
      return { workflows: await engine.listWorkflowDefinitions(limit) };
    }
  );

  app.get<{ Querystring: DashboardListQuery }>(
    "/internal/dashboard/executions",
    { preHandler: authorizeInternal },
    async (request, reply) => {
      const limit = request.query.limit === undefined ? 100 : Number(request.query.limit);
      if (!Number.isInteger(limit) || limit < 1 || limit > 200) {
        return reply.status(400).send({ error: "INVALID_REQUEST", message: "limit must be an integer between 1 and 200" });
      }
      const validStatuses = ["PENDING", "RUNNING", "WAITING", "COMPLETED", "FAILED", "CANCELLED"] as const;
      const status = request.query.status;
      if (status !== undefined && !validStatuses.includes(status as typeof validStatuses[number])) {
        return reply.status(400).send({ error: "INVALID_REQUEST", message: "status is invalid" });
      }
      const workflowName = request.query.workflowName;
      if (workflowName !== undefined && (!workflowName.trim() || workflowName.length > 128)) {
        return reply.status(400).send({ error: "INVALID_REQUEST", message: "workflowName is invalid" });
      }
      const executions = await engine.listExecutions({
        limit,
        ...(status === undefined ? {} : { status: status as typeof validStatuses[number] }),
        ...(workflowName === undefined ? {} : { workflowName })
      });
      return { executions };
    }
  );

  app.get<{ Querystring: DashboardListQuery }>(
    "/internal/dashboard/executors",
    { preHandler: authorizeInternal },
    async (request, reply) => {
      const limit = request.query.limit === undefined ? 100 : Number(request.query.limit);
      if (!Number.isInteger(limit) || limit < 1 || limit > 200) {
        return reply.status(400).send({ error: "INVALID_REQUEST", message: "limit must be an integer between 1 and 200" });
      }
      return { executors: await engine.listExecutorActivity(limit) };
    }
  );

  app.get<{ Params: { executionId: string } }>(
    "/internal/dashboard/executions/:executionId",
    { preHandler: authorizeInternal },
    async (request, reply) => {
      const execution = await engine.getExecution(request.params.executionId);
      if (!execution) {
        return reply.status(404).send({ error: "NOT_FOUND", message: "Execution does not exist" });
      }
      const [steps, history] = await Promise.all([
        engine.listSteps(execution.id),
        engine.listHistory(execution.id, null, 200)
      ]);
      return { execution, steps, history };
    }
  );

  return app;
}
