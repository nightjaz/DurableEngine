import { DurableEngine } from "@durable-engine/core";
import { exampleWorkflows } from "@durable-engine/examples";
import { HttpExecutionAdapter } from "@durable-engine/executor-http";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { buildApi } from "./app.js";

const connectionString = process.env.DATABASE_URL;
if (!connectionString) throw new Error("DATABASE_URL is required");
const internalApiToken = process.env.INTERNAL_API_TOKEN;
if (!internalApiToken) throw new Error("INTERNAL_API_TOKEN is required");
const port = Number(process.env.PORT ?? 3000);
const host = process.env.HOST ?? "0.0.0.0";
const executionAdapter = new HttpExecutionAdapter({
  baseUrl: process.env.EXECUTOR_BASE_URL ?? `http://127.0.0.1:${port}`,
  bearerToken: internalApiToken,
  timeoutMs: Number(process.env.EXECUTOR_TIMEOUT_MS ?? 30_000)
});

const pool = new Pool({ connectionString, max: 10 });
await migrate(pool);

const engine = new DurableEngine(new PostgresExecutionStore(pool), exampleWorkflows, {
  logger: {
    log(record) {
      console.log(JSON.stringify(record));
    }
  }
});
await engine.initialize();

const app = buildApi(engine, {
  internalApiToken,
  executionAdapter,
  ...(process.env.DASHBOARD_PUBLIC_ORIGIN === undefined
    ? {}
    : { dashboardPublicOrigin: process.env.DASHBOARD_PUBLIC_ORIGIN })
});

const shutdown = async () => {
  await app.close();
  await pool.end();
};
process.on("SIGINT", () => void shutdown());
process.on("SIGTERM", () => void shutdown());

await app.listen({ port, host });
