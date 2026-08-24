import { VercelExecutionAdapter } from "@durable-engine/executor-vercel";
import { describe, expect, it, vi } from "vitest";
import { executionAdapterConformance } from "./execution-adapter-conformance.js";

const token = "vercel-internal-token-that-is-at-least-32-characters";

executionAdapterConformance("Vercel", (request) => new VercelExecutionAdapter({
  deploymentUrl: "https://provider.example.test/",
  internalApiToken: token,
  fetchImplementation: request
}));

describe("Vercel provider behavior", () => {
  it("adds the official protection-bypass header when configured", async () => {
    const request = vi.fn<typeof fetch>().mockResolvedValue(new Response("{}", { status: 200 }));
    const adapter = new VercelExecutionAdapter({
      deploymentUrl: "https://project.vercel.app",
      internalApiToken: token,
      protectionBypassSecret: "vercel-automation-secret",
      fetchImplementation: request
    });

    await adapter.dispatch({ workflowExecutionId: "execution-1" });

    expect(request.mock.calls[0]?.[1]?.headers).toMatchObject({
      "x-vercel-protection-bypass": "vercel-automation-secret"
    });
  });
});
