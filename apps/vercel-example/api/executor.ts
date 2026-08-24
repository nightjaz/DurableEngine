import { DurableEngine } from "@durable-engine/core";
import { exampleWorkflows } from "@durable-engine/examples";
import { createVercelExecutionHandler } from "@durable-engine/executor-vercel";
import { Pool, PostgresExecutionStore } from "@durable-engine/postgres";

const connectionString = process.env.DATABASE_URL;
if (!connectionString) throw new Error("DATABASE_URL is required");
const internalApiToken = process.env.INTERNAL_API_TOKEN;
if (!internalApiToken) throw new Error("INTERNAL_API_TOKEN is required");

const pool = new Pool({ connectionString, max: 1, connectionTimeoutMillis: 10_000 });
const engine = new DurableEngine(new PostgresExecutionStore(pool), exampleWorkflows);
const initialized = engine.initialize();
const execute = createVercelExecutionHandler(engine, internalApiToken);

export default {
  async fetch(request: Request): Promise<Response> {
    await initialized;
    const url = new URL(request.url);
    const executionId = url.searchParams.get("executionId");
    if (!executionId) {
      return Response.json({ error: "INVALID_REQUEST", message: "executionId is required" }, { status: 400 });
    }
    const executorUrl = new URL(
      `/internal/executions/${encodeURIComponent(executionId)}/run-next`,
      url
    );
    return execute(new Request(executorUrl, request));
  }
};
