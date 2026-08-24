import type { ExecutionAdapter } from "@durable-engine/core";
import { describe, expect, it, vi } from "vitest";

export function executionAdapterConformance(
  name: string,
  createAdapter: (request: typeof fetch) => ExecutionAdapter
) {
  describe(`${name} execution-adapter conformance`, () => {
    it("sends one bounded authenticated hint containing only the execution identifier", async () => {
      const request = vi.fn<typeof fetch>().mockResolvedValue(new Response("{}", { status: 200 }));
      const adapter = createAdapter(request);

      await adapter.dispatch({ workflowExecutionId: "execution/id" });

      expect(request).toHaveBeenCalledOnce();
      expect(String(request.mock.calls[0]?.[0])).toContain(
        "/internal/executions/execution%2Fid/run-next"
      );
      const init = request.mock.calls[0]?.[1];
      expect(init).toMatchObject({ method: "POST", body: "{}" });
      expect(init?.headers).toMatchObject({
        authorization: expect.stringMatching(/^Bearer /),
        "content-type": "application/json"
      });
    });

    it("surfaces provider delivery failure without claiming workflow work", async () => {
      const request = vi.fn<typeof fetch>().mockResolvedValue(
        new Response("provider unavailable", { status: 503 })
      );
      const adapter = createAdapter(request);

      await expect(adapter.dispatch({ workflowExecutionId: "execution-1" })).rejects.toThrow(
        /executor returned 503: provider unavailable/
      );
    });

    it("validates the dispatch identifier before making a request", async () => {
      const request = vi.fn<typeof fetch>();
      const adapter = createAdapter(request);
      await expect(adapter.dispatch({ workflowExecutionId: "  " })).rejects.toThrow(
        "workflowExecutionId cannot be empty"
      );
      expect(request).not.toHaveBeenCalled();
    });
  });
}
