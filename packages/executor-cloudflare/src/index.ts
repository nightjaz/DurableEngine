import type { DispatchableTask, ExecutionAdapter } from "@durable-engine/core";
export { createExecutionFetchHandler as createCloudflareExecutionHandler } from "@durable-engine/executor-http";

export interface CloudflareServiceBinding {
  fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response>;
}

interface CloudflareAdapterBaseOptions {
  internalApiToken: string;
  timeoutMs?: number;
}

export interface CloudflarePublicWorkerOptions extends CloudflareAdapterBaseOptions {
  workerUrl: string;
  serviceBinding?: never;
  serviceBindingOrigin?: never;
  accessClientId?: string;
  accessClientSecret?: string;
  fetchImplementation?: typeof fetch;
}

export interface CloudflareServiceBindingOptions extends CloudflareAdapterBaseOptions {
  serviceBinding: CloudflareServiceBinding;
  serviceBindingOrigin?: string;
  workerUrl?: never;
  accessClientId?: never;
  accessClientSecret?: never;
  fetchImplementation?: never;
}

export type CloudflareExecutionAdapterOptions =
  | CloudflarePublicWorkerOptions
  | CloudflareServiceBindingOptions;

export class CloudflareExecutionAdapter implements ExecutionAdapter {
  private readonly origin: string;
  private readonly timeoutMs: number;

  constructor(private readonly options: CloudflareExecutionAdapterOptions) {
    this.origin = (
      "serviceBinding" in options
        ? options.serviceBindingOrigin ?? "https://durable-engine.internal"
        : options.workerUrl
    ).replace(/\/+$/, "");
    if (!this.origin) throw new Error("workerUrl or serviceBindingOrigin is required");
    if (options.internalApiToken.length < 32) {
      throw new Error("internalApiToken must contain at least 32 characters");
    }
    if ("workerUrl" in options) {
      const oneAccessCredential = Boolean(options.accessClientId) !== Boolean(options.accessClientSecret);
      if (oneAccessCredential) {
        throw new Error("accessClientId and accessClientSecret must be supplied together");
      }
    }
    this.timeoutMs = options.timeoutMs ?? 30_000;
    if (!Number.isInteger(this.timeoutMs) || this.timeoutMs < 1_000 || this.timeoutMs > 900_000) {
      throw new Error("timeoutMs must be an integer between 1000 and 900000");
    }
  }

  async dispatch(task: DispatchableTask): Promise<void> {
    if (!task.workflowExecutionId.trim()) throw new Error("workflowExecutionId cannot be empty");
    const headers: Record<string, string> = {
      authorization: `Bearer ${this.options.internalApiToken}`,
      "content-type": "application/json"
    };
    if ("workerUrl" in this.options && this.options.accessClientId && this.options.accessClientSecret) {
      headers["CF-Access-Client-Id"] = this.options.accessClientId;
      headers["CF-Access-Client-Secret"] = this.options.accessClientSecret;
    }
    const url = `${this.origin}/internal/executions/${encodeURIComponent(task.workflowExecutionId)}/run-next`;
    const init: RequestInit = {
      method: "POST",
      headers,
      body: "{}",
      signal: AbortSignal.timeout(this.timeoutMs)
    };
    const response = "serviceBinding" in this.options
      ? await this.options.serviceBinding.fetch(url, init)
      : await (this.options.fetchImplementation ?? fetch)(url, init);
    if (!response.ok) {
      const detail = (await response.text()).slice(0, 500);
      throw new Error(`Cloudflare executor returned ${response.status}${detail ? `: ${detail}` : ""}`);
    }
  }
}
