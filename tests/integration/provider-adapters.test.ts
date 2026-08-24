import { DispatchCoordinator, DurableEngine } from "@durable-engine/core";
import { CloudflareExecutionAdapter } from "@durable-engine/executor-cloudflare";
import { VercelExecutionAdapter } from "@durable-engine/executor-vercel";
import { documentPipeline } from "@durable-engine/examples";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { buildApi } from "../../apps/api/src/app.js";

const databaseUrl = process.env.DATABASE_URL;
const describeWithDatabase = databaseUrl ? describe : describe.skip;
const token = "provider-test-token-that-is-at-least-32-characters";

describeWithDatabase("provider adapter compatibility", () => {
  const pool = new Pool({ connectionString: databaseUrl, max: 10 });
  let engine: DurableEngine;
  let app: ReturnType<typeof buildApi>;

  beforeAll(async () => {
    await migrate(pool);
  });

  beforeEach(async () => {
    await pool.query(
      `TRUNCATE external_events, workflow_events, step_effects, step_attempts,
       step_executions, workflow_executions, workflow_definitions CASCADE`
    );
    engine = new DurableEngine(new PostgresExecutionStore(pool), [documentPipeline]);
    await engine.initialize();
    app = buildApi(engine, { internalApiToken: token, logger: false });
  });

  afterAll(async () => {
    await pool.end();
  });

  afterEach(async () => {
    await app.close();
  });

  function apiFetch(): typeof fetch {
    return async (input, init) => {
      const url = new URL(String(input));
      const headers = init?.headers ? Object.fromEntries(new Headers(init.headers)) : undefined;
      const injected = await app.inject({
        method: (init?.method ?? "GET") as "GET" | "POST",
        url: `${url.pathname}${url.search}`,
        ...(headers === undefined ? {} : { headers }),
        ...(typeof init?.body === "string" ? { payload: init.body } : {})
      });
      return new Response(injected.body, { status: injected.statusCode });
    };
  }

  const providers: Array<{
    name: string;
    create: (request: typeof fetch) => VercelExecutionAdapter | CloudflareExecutionAdapter;
  }> = [
    {
      name: "Vercel",
      create: (request) => new VercelExecutionAdapter({
        deploymentUrl: "https://provider.test",
        internalApiToken: token,
        fetchImplementation: request
      })
    },
    {
      name: "Cloudflare",
      create: (request) => new CloudflareExecutionAdapter({
        workerUrl: "https://provider.test",
        internalApiToken: token,
        fetchImplementation: request
      })
    }
  ];

  for (const provider of providers) {
    it(`runs the same sample workflow through ${provider.name} without core changes`, async () => {
      const adapter = provider.create(apiFetch());
      const execution = await engine.start({
        workflowName: documentPipeline.name,
        input: { document: `${provider.name} document` }
      });
      const dispatcher = new DispatchCoordinator(engine, adapter);

      for (let position = 0; position < documentPipeline.steps.length; position += 1) {
        expect(await dispatcher.dispatchReady(10)).toMatchObject({
          attempted: 1,
          delivered: 1,
          failed: 0
        });
      }

      const completed = await engine.getExecution(execution.id);
      expect(completed?.status).toBe("COMPLETED");
      expect(completed?.output).toMatchObject({
        characterCount: `${provider.name} document`.length,
        generatedBy: "generate-report"
      });
    });
  }
});
