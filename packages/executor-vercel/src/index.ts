import type { DispatchableTask, ExecutionAdapter } from "@durable-engine/core";
export { createExecutionFetchHandler as createVercelExecutionHandler } from "@durable-engine/executor-http";

export interface VercelExecutionAdapterOptions {
  deploymentUrl: string;
  internalApiToken: string;
  protectionBypassSecret?: string;
  timeoutMs?: number;
  fetchImplementation?: typeof fetch;
}

export class VercelExecutionAdapter implements ExecutionAdapter {
  private readonly deploymentUrl: string;
  private readonly timeoutMs: number;
  private readonly request: typeof fetch;

  constructor(private readonly options: VercelExecutionAdapterOptions) {
    this.deploymentUrl = options.deploymentUrl.replace(/\/+$/, "");
    if (!this.deploymentUrl) throw new Error("deploymentUrl is required");
    if (options.internalApiToken.length < 32) {
      throw new Error("internalApiToken must contain at least 32 characters");
    }
    if (options.protectionBypassSecret !== undefined && !options.protectionBypassSecret.trim()) {
      throw new Error("protectionBypassSecret cannot be empty");
    }
    this.timeoutMs = options.timeoutMs ?? 30_000;
    if (!Number.isInteger(this.timeoutMs) || this.timeoutMs < 1_000 || this.timeoutMs > 900_000) {
      throw new Error("timeoutMs must be an integer between 1000 and 900000");
    }
    this.request = options.fetchImplementation ?? fetch;
  }

  async dispatch(task: DispatchableTask): Promise<void> {
    if (!task.workflowExecutionId.trim()) throw new Error("workflowExecutionId cannot be empty");
    const headers: Record<string, string> = {
      authorization: `Bearer ${this.options.internalApiToken}`,
      "content-type": "application/json"
    };
    if (this.options.protectionBypassSecret) {
      headers["x-vercel-protection-bypass"] = this.options.protectionBypassSecret;
    }
    const response = await this.request(
      `${this.deploymentUrl}/internal/executions/${encodeURIComponent(task.workflowExecutionId)}/run-next`,
      {
        method: "POST",
        headers,
        body: "{}",
        signal: AbortSignal.timeout(this.timeoutMs)
      }
    );
    if (!response.ok) {
      const detail = (await response.text()).slice(0, 500);
      throw new Error(`Vercel executor returned ${response.status}${detail ? `: ${detail}` : ""}`);
    }
  }
}
