import type { DispatchableTask, ExecutionAdapter } from "@durable-engine/core";
import { DurableEngineError } from "@durable-engine/core";

export interface HttpExecutionAdapterOptions {
  baseUrl: string;
  bearerToken: string;
  timeoutMs?: number;
  fetchImplementation?: typeof fetch;
}

export class HttpExecutionAdapter implements ExecutionAdapter {
  private readonly baseUrl: string;
  private readonly timeoutMs: number;
  private readonly request: typeof fetch;

  constructor(private readonly options: HttpExecutionAdapterOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    if (!this.baseUrl) throw new Error("baseUrl is required");
    if (options.bearerToken.length < 32) {
      throw new Error("bearerToken must contain at least 32 characters");
    }
    this.timeoutMs = options.timeoutMs ?? 30_000;
    if (!Number.isInteger(this.timeoutMs) || this.timeoutMs < 1_000 || this.timeoutMs > 900_000) {
      throw new Error("timeoutMs must be an integer between 1000 and 900000");
    }
    this.request = options.fetchImplementation ?? fetch;
  }

  async dispatch(task: DispatchableTask): Promise<void> {
    if (!task.workflowExecutionId.trim()) throw new Error("workflowExecutionId cannot be empty");
    const response = await this.request(
      `${this.baseUrl}/internal/executions/${encodeURIComponent(task.workflowExecutionId)}/run-next`,
      {
        method: "POST",
        headers: {
          authorization: `Bearer ${this.options.bearerToken}`,
          "content-type": "application/json"
        },
        body: "{}",
        signal: AbortSignal.timeout(this.timeoutMs)
      }
    );
    if (!response.ok) {
      const detail = (await response.text()).slice(0, 500);
      throw new Error(`HTTP executor returned ${response.status}${detail ? `: ${detail}` : ""}`);
    }
  }
}

interface BoundedExecutor {
  executeNext(workflowExecutionId: string): Promise<unknown>;
}

export function createExecutionFetchHandler(
  engine: BoundedExecutor,
  internalApiToken: string
): (request: Request) => Promise<Response> {
  if (internalApiToken.length < 32) {
    throw new Error("internalApiToken must contain at least 32 characters");
  }
  return async (request) => {
    if (request.method !== "POST") {
      return Response.json({ error: "METHOD_NOT_ALLOWED" }, { status: 405 });
    }
    const supplied = request.headers.get("authorization") ?? "";
    if (!constantTimeEqual(supplied, `Bearer ${internalApiToken}`)) {
      return Response.json(
        { error: "UNAUTHORIZED", message: "Valid internal bearer token required" },
        { status: 401 }
      );
    }
    const match = new URL(request.url).pathname.match(
      /^\/internal\/executions\/([^/]+)\/run-next\/?$/
    );
    if (!match?.[1]) {
      return Response.json({ error: "NOT_FOUND", message: "Executor route does not exist" }, { status: 404 });
    }
    let workflowExecutionId: string;
    try {
      workflowExecutionId = decodeURIComponent(match[1]);
    } catch {
      return Response.json({ error: "INVALID_REQUEST", message: "Invalid execution identifier" }, { status: 400 });
    }
    try {
      return Response.json(await engine.executeNext(workflowExecutionId));
    } catch (error) {
      if (error instanceof DurableEngineError) {
        return Response.json({ error: error.code, message: error.message }, { status: error.statusCode });
      }
      return Response.json({ error: "INTERNAL_ERROR", message: "Internal server error" }, { status: 500 });
    }
  };
}

function constantTimeEqual(left: string, right: string): boolean {
  const encoder = new TextEncoder();
  const a = encoder.encode(left);
  const b = encoder.encode(right);
  let difference = a.length ^ b.length;
  const length = Math.max(a.length, b.length);
  for (let index = 0; index < length; index += 1) {
    difference |= (a[index] ?? 0) ^ (b[index] ?? 0);
  }
  return difference === 0;
}
