import type { JsonValue } from "@durable-engine/core";
import {
  DurableClient,
  DurableClientError,
  defineDagWorkflow,
  defineWorkflow,
  dependsOn,
  exponentialRetry,
  fixedRetry,
  jsonSchema,
  run,
  sleep,
  waitForEvent
} from "@durable-engine/sdk";
import { describe, expect, it, vi } from "vitest";

describe("typed workflow SDK", () => {
  it("builds stable fingerprints and changes them for reconstruction metadata", () => {
    const build = (revision: string, eventName = "approved") => defineWorkflow({
      name: "fingerprinted",
      version: 1,
      inputSchema: jsonSchema<string>("input-v1", (value) => String(value)),
      steps: [
        run<string, string>("prepare", (input) => input, { revision }),
        sleep<string>("delay", "1m"),
        waitForEvent<string>("approval", eventName)
      ]
    });

    expect(build("1").definitionFingerprint).toBe(build("1").definitionFingerprint);
    expect(build("1").definitionFingerprint).not.toBe(build("2").definitionFingerprint);
    expect(build("1").definitionFingerprint).not.toBe(build("1", "rejected").definitionFingerprint);
  });

  it("provides complete fixed and exponential retry policies", () => {
    expect(fixedRetry(3, "5s", ["NetworkError"])).toEqual({
      maxAttempts: 3,
      initialDelayMs: 5_000,
      multiplier: 1,
      maxDelayMs: 5_000,
      retryableErrorNames: ["NetworkError"]
    });
    expect(exponentialRetry({ maxAttempts: 4, initialDelay: "1s", maxDelay: "1m" })).toMatchObject({
      maxAttempts: 4,
      initialDelayMs: 1_000,
      multiplier: 2,
      maxDelayMs: 60_000
    });
  });

  it("includes DAG dependencies in deterministic definition fingerprints", () => {
    const build = (dependency: string) => defineDagWorkflow({
      name: "typed-dag",
      version: 1,
      steps: [
        dependsOn(run<JsonValue, JsonValue>("root", (input) => input, { revision: "1" }), []),
        dependsOn(run<JsonValue, JsonValue>("child", (input) => input, { revision: "1" }), [dependency])
      ]
    });
    expect(build("root").definitionFingerprint).toBe(build("root").definitionFingerprint);
    expect(build("root").definitionFingerprint).not.toBe(build("child").definitionFingerprint);
  });

  it("rejects incompatible adjacent step types at compile time", () => {
    const invalidChainCompileCheck = () => defineWorkflow({
        name: "invalid-chain",
        version: 1,
        // @ts-expect-error number output cannot feed a string input
        steps: [
          run<string, number>("one", () => 1, { revision: "1" }),
          run<string, string>("two", (value) => value, { revision: "1" })
        ]
      });
    expect(invalidChainCompileCheck).toBeTypeOf("function");
  });
});

describe("DurableClient", () => {
  const workflow = defineWorkflow({
    name: "client-workflow",
    version: 3,
    steps: [run<JsonValue, JsonValue>("only", (input) => input, { revision: "1" })]
  });

  it("starts typed workflows and converts wire timestamps", async () => {
    const request = vi.fn<typeof fetch>().mockResolvedValue(new Response(JSON.stringify({
      id: "execution-1",
      definitionId: "definition-1",
      definitionName: workflow.name,
      definitionVersion: 3,
      status: "RUNNING",
      input: { value: 1 },
      output: null,
      idempotencyKey: "start-1",
      createdAt: "2030-01-01T00:00:00.000Z",
      updatedAt: "2030-01-01T00:00:00.000Z",
      completedAt: null
    }), { status: 201, headers: { "content-type": "application/json" } }));
    const client = new DurableClient({
      baseUrl: "https://engine.test/",
      fetchImplementation: request
    });

    const execution = await client.start(workflow, { value: 1 }, { idempotencyKey: "start-1" });

    expect(execution.createdAt).toBeInstanceOf(Date);
    expect(request.mock.calls[0]?.[0]).toBe(
      "https://engine.test/v1/workflows/client-workflow/executions"
    );
    expect(JSON.parse(String(request.mock.calls[0]?.[1]?.body))).toEqual({
      input: { value: 1 },
      version: 3,
      idempotencyKey: "start-1"
    });
  });

  it("surfaces structured API failures", async () => {
    const request = vi.fn<typeof fetch>().mockResolvedValue(new Response(JSON.stringify({
      error: "CONFLICT",
      message: "duplicate key changed"
    }), { status: 409, headers: { "content-type": "application/json" } }));
    const client = new DurableClient({ baseUrl: "https://engine.test", fetchImplementation: request });

    await expect(client.start(workflow, null)).rejects.toEqual(
      new DurableClientError("duplicate key changed", 409, "CONFLICT")
    );
  });
});
