import { DurableEngine } from "@durable-engine/core";
import { exampleWorkflows } from "@durable-engine/examples";
import { createCloudflareExecutionHandler } from "@durable-engine/executor-cloudflare";
import { Pool, PostgresExecutionStore } from "@durable-engine/postgres";

interface CloudflareEnv {
  HYPERDRIVE: { connectionString: string };
  INTERNAL_API_TOKEN: string;
}

export default {
  async fetch(request: Request, env: CloudflareEnv): Promise<Response> {
    const pool = new Pool({
      connectionString: env.HYPERDRIVE.connectionString,
      max: 1,
      connectionTimeoutMillis: 10_000
    });
    try {
      const engine = new DurableEngine(new PostgresExecutionStore(pool), exampleWorkflows);
      await engine.initialize();
      return createCloudflareExecutionHandler(engine, env.INTERNAL_API_TOKEN)(request);
    } finally {
      await pool.end();
    }
  }
};
