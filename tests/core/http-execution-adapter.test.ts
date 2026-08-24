import { createExecutionFetchHandler, HttpExecutionAdapter } from "@durable-engine/executor-http";
import { describe, expect, it, vi } from "vitest";

describe("HTTP execution adapter", () => {
  const token = "adapter-test-token-that-is-at-least-32-characters";

  it("posts only the execution identifier through the URL with bearer authentication", async () => {
    const request = vi.fn<typeof fetch>().mockResolvedValue(new Response("{}", { status: 200 }));
    const adapter = new HttpExecutionAdapter({
      baseUrl: "https://executor.example.test/",
      bearerToken: token,
      fetchImplementation: request
    });

    await adapter.dispatch({ workflowExecutionId: "execution/id" });

    expect(request).toHaveBeenCalledOnce();
    expect(request.mock.calls[0]?.[0]).toBe(
      "https://executor.example.test/internal/executions/execution%2Fid/run-next"
    );
    expect(request.mock.calls[0]?.[1]).toMatchObject({
      method: "POST",
      headers: {
        authorization: `Bearer ${token}`,
        "content-type": "application/json"
      },
      body: "{}"
    });
  });

  it("rejects non-success responses so a coordinator can retry later", async () => {
    const request = vi.fn<typeof fetch>().mockResolvedValue(
      new Response("temporarily unavailable", { status: 503 })
    );
    const adapter = new HttpExecutionAdapter({
      baseUrl: "https://executor.example.test",
      bearerToken: token,
      fetchImplementation: request
    });

    await expect(adapter.dispatch({ workflowExecutionId: "execution-1" })).rejects.toThrow(
      "HTTP executor returned 503: temporarily unavailable"
    );
  });
});

describe("portable execution fetch handler", () => {
  const token = "handler-test-token-that-is-at-least-32-characters";

  it("authenticates and executes exactly the identifier in the route", async () => {
    const executeNext = vi.fn(async (executionId: string) => ({ executionId, executed: true }));
    const handler = createExecutionFetchHandler({ executeNext }, token);
    const response = await handler(new Request(
      "https://executor.test/internal/executions/execution%2Fone/run-next",
      { method: "POST", headers: { authorization: `Bearer ${token}` } }
    ));

    expect(response.status).toBe(200);
    expect(executeNext).toHaveBeenCalledOnce();
    expect(executeNext).toHaveBeenCalledWith("execution/one");
  });

  it("rejects unauthenticated requests before engine access", async () => {
    const executeNext = vi.fn(async () => ({}));
    const handler = createExecutionFetchHandler({ executeNext }, token);
    const response = await handler(new Request(
      "https://executor.test/internal/executions/execution-1/run-next",
      { method: "POST" }
    ));

    expect(response.status).toBe(401);
    expect(executeNext).not.toHaveBeenCalled();
  });
});
