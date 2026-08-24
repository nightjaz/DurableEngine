import {
  CloudflareExecutionAdapter,
  type CloudflareServiceBinding
} from "@durable-engine/executor-cloudflare";
import { describe, expect, it, vi } from "vitest";
import { executionAdapterConformance } from "./execution-adapter-conformance.js";

const token = "cloudflare-internal-token-that-is-at-least-32-characters";

executionAdapterConformance("Cloudflare public Worker", (request) => new CloudflareExecutionAdapter({
  workerUrl: "https://provider.example.test/",
  internalApiToken: token,
  fetchImplementation: request
}));

describe("Cloudflare provider behavior", () => {
  it("adds both official Access service-token headers when configured", async () => {
    const request = vi.fn<typeof fetch>().mockResolvedValue(new Response("{}", { status: 200 }));
    const adapter = new CloudflareExecutionAdapter({
      workerUrl: "https://engine.example.workers.dev",
      internalApiToken: token,
      accessClientId: "client-id.access",
      accessClientSecret: "client-secret",
      fetchImplementation: request
    });

    await adapter.dispatch({ workflowExecutionId: "execution-1" });

    expect(request.mock.calls[0]?.[1]?.headers).toMatchObject({
      "CF-Access-Client-Id": "client-id.access",
      "CF-Access-Client-Secret": "client-secret"
    });
  });

  it("dispatches privately through a Worker service binding", async () => {
    const serviceBinding: CloudflareServiceBinding = {
      fetch: vi.fn(async () => new Response("{}", { status: 200 }))
    };
    const adapter = new CloudflareExecutionAdapter({
      serviceBinding,
      serviceBindingOrigin: "https://engine.internal",
      internalApiToken: token
    });

    await adapter.dispatch({ workflowExecutionId: "execution-2" });

    expect(serviceBinding.fetch).toHaveBeenCalledOnce();
    expect(serviceBinding.fetch).toHaveBeenCalledWith(
      "https://engine.internal/internal/executions/execution-2/run-next",
      expect.objectContaining({ method: "POST", body: "{}" })
    );
  });

  it("requires a complete Access service-token pair", () => {
    expect(() => new CloudflareExecutionAdapter({
      workerUrl: "https://engine.example.workers.dev",
      internalApiToken: token,
      accessClientId: "client-id.access"
    })).toThrow("accessClientId and accessClientSecret must be supplied together");
  });
});
