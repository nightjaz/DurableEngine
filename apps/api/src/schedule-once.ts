import { DispatchCoordinator } from "@durable-engine/core";
import { HttpExecutionAdapter } from "@durable-engine/executor-http";
import { Pool, PostgresExecutionStore } from "@durable-engine/postgres";

const connectionString = process.env.DATABASE_URL;
if (!connectionString) throw new Error("DATABASE_URL is required");

const retryLimit = Number(process.env.RETRY_BATCH_SIZE ?? 100);
const timerLimit = Number(process.env.TIMER_BATCH_SIZE ?? 100);
if (!Number.isInteger(retryLimit) || retryLimit < 1 || retryLimit > 1_000) {
  throw new Error("RETRY_BATCH_SIZE must be an integer between 1 and 1000");
}
if (!Number.isInteger(timerLimit) || timerLimit < 1 || timerLimit > 1_000) {
  throw new Error("TIMER_BATCH_SIZE must be an integer between 1 and 1000");
}

const pool = new Pool({ connectionString, max: 2, connectionTimeoutMillis: 10_000 });
try {
  const store = new PostgresExecutionStore(pool);
  const promotedRetries = await store.promoteDueRetries(retryLimit);
  const wokenTimers = await store.wakeDueTimers(timerLimit);
  const executorBaseUrl = process.env.EXECUTOR_BASE_URL;
  const internalApiToken = process.env.INTERNAL_API_TOKEN;
  const dispatch = executorBaseUrl && internalApiToken
    ? await new DispatchCoordinator(
        store,
        new HttpExecutionAdapter({ baseUrl: executorBaseUrl, bearerToken: internalApiToken })
      ).dispatchReady(Math.max(retryLimit, timerLimit))
    : null;
  console.log(JSON.stringify({
    promotedRetries,
    wokenTimers,
    dispatch,
    retryLimit,
    timerLimit,
    completedAt: new Date().toISOString()
  }));
} finally {
  await pool.end();
}
