import { DispatchCoordinator } from "@durable-engine/core";
import { HttpExecutionAdapter } from "@durable-engine/executor-http";
import { Pool, PostgresExecutionStore } from "@durable-engine/postgres";

const connectionString = process.env.DATABASE_URL;
if (!connectionString) throw new Error("DATABASE_URL is required");

const limit = Number(process.env.RECOVERY_BATCH_SIZE ?? 100);
if (!Number.isInteger(limit) || limit < 1 || limit > 1_000) {
  throw new Error("RECOVERY_BATCH_SIZE must be an integer between 1 and 1000");
}

const pool = new Pool({ connectionString, max: 2, connectionTimeoutMillis: 10_000 });
try {
  const store = new PostgresExecutionStore(pool);
  const recovered = await store.recoverExpiredLeases(limit);
  const executorBaseUrl = process.env.EXECUTOR_BASE_URL;
  const internalApiToken = process.env.INTERNAL_API_TOKEN;
  const dispatch = executorBaseUrl && internalApiToken
    ? await new DispatchCoordinator(
        store,
        new HttpExecutionAdapter({ baseUrl: executorBaseUrl, bearerToken: internalApiToken })
      ).dispatchReady(limit)
    : null;
  console.log(JSON.stringify({ recovered, dispatch, limit, completedAt: new Date().toISOString() }));
} finally {
  await pool.end();
}
