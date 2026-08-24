import type {
  ExternalEventRecord,
  JsonValue,
  StepExecutionRecord,
  WorkflowHistoryPage,
  WorkflowExecutionRecord
} from "@durable-engine/core";
import type { TypedWorkflowDefinition } from "./builder.js";

export type TypedWorkflowExecution<I extends JsonValue, O extends JsonValue> =
  Omit<WorkflowExecutionRecord, "input" | "output"> & { input: I; output: O | null };

export interface DurableClientOptions {
  baseUrl: string;
  fetchImplementation?: typeof fetch;
  headers?: Record<string, string>;
}

export interface StartOptions {
  idempotencyKey?: string;
}

export class DurableClientError extends Error {
  constructor(
    message: string,
    readonly statusCode: number,
    readonly code: string
  ) {
    super(message);
    this.name = "DurableClientError";
  }
}

export class DurableClient {
  private readonly baseUrl: string;
  private readonly requestImplementation: typeof fetch;

  constructor(private readonly options: DurableClientOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    if (!this.baseUrl) throw new Error("baseUrl is required");
    this.requestImplementation = options.fetchImplementation ?? fetch;
  }

  async start<I extends JsonValue, O extends JsonValue>(
    workflow: TypedWorkflowDefinition<I, O>,
    input: I,
    options: StartOptions = {}
  ): Promise<TypedWorkflowExecution<I, O>> {
    const row = await this.request<Record<string, unknown>>(
      `/v1/workflows/${encodeURIComponent(workflow.name)}/executions`,
      {
        method: "POST",
        body: JSON.stringify({
          input,
          version: workflow.version,
          ...(options.idempotencyKey === undefined ? {} : { idempotencyKey: options.idempotencyKey })
        })
      }
    );
    return mapExecution(row) as TypedWorkflowExecution<I, O>;
  }

  async getExecution(
    workflowExecutionId: string
  ): Promise<WorkflowExecutionRecord> {
    return mapExecution(await this.request<Record<string, unknown>>(
      `/v1/executions/${encodeURIComponent(workflowExecutionId)}`
    ));
  }

  async listSteps(workflowExecutionId: string): Promise<StepExecutionRecord[]> {
    const response = await this.request<{ steps: Array<Record<string, unknown>> }>(
      `/v1/executions/${encodeURIComponent(workflowExecutionId)}/steps`
    );
    return response.steps.map(mapStep);
  }

  async listHistory(
    workflowExecutionId: string,
    options: { after?: string; limit?: number } = {}
  ): Promise<WorkflowHistoryPage> {
    const query = new URLSearchParams();
    if (options.after !== undefined) query.set("after", options.after);
    if (options.limit !== undefined) query.set("limit", String(options.limit));
    const suffix = query.size === 0 ? "" : `?${query}`;
    const page = await this.request<{
      events: Array<Record<string, unknown>>;
      nextCursor: string | null;
    }>(`/v1/executions/${encodeURIComponent(workflowExecutionId)}/history${suffix}`);
    return {
      events: page.events.map((event) => ({
        ...(event as unknown as WorkflowHistoryPage["events"][number]),
        createdAt: new Date(String(event.createdAt))
      })),
      nextCursor: page.nextCursor
    };
  }

  async publishEvent<P extends JsonValue>(
    workflowExecutionId: string,
    eventName: string,
    payload: P,
    deduplicationKey: string
  ): Promise<ExternalEventRecord> {
    const row = await this.request<Record<string, unknown>>(
      `/v1/executions/${encodeURIComponent(workflowExecutionId)}/events/${encodeURIComponent(eventName)}`,
      { method: "POST", body: JSON.stringify({ payload, deduplicationKey }) }
    );
    return {
      ...(row as unknown as ExternalEventRecord),
      createdAt: new Date(String(row.createdAt)),
      consumedAt: row.consumedAt === null ? null : new Date(String(row.consumedAt))
    };
  }

  private async request<T>(path: string, init: RequestInit = {}): Promise<T> {
    const response = await this.requestImplementation(`${this.baseUrl}${path}`, {
      ...init,
      headers: {
        "content-type": "application/json",
        ...this.options.headers,
        ...Object.fromEntries(new Headers(init.headers))
      }
    });
    const body = await response.json() as Record<string, unknown>;
    if (!response.ok) {
      throw new DurableClientError(
        typeof body.message === "string" ? body.message : `Request failed with HTTP ${response.status}`,
        response.status,
        typeof body.error === "string" ? body.error : "REQUEST_FAILED"
      );
    }
    return body as T;
  }
}

function mapExecution(row: Record<string, unknown>): WorkflowExecutionRecord {
  return {
    ...(row as unknown as WorkflowExecutionRecord),
    createdAt: new Date(String(row.createdAt)),
    updatedAt: new Date(String(row.updatedAt)),
    completedAt: row.completedAt === null ? null : new Date(String(row.completedAt))
  };
}

function mapStep(row: Record<string, unknown>): StepExecutionRecord {
  return {
    ...(row as unknown as StepExecutionRecord),
    dependencies: Array.isArray(row.dependencies) ? row.dependencies as string[] : [],
    nextAttemptAt: row.nextAttemptAt === null ? null : new Date(String(row.nextAttemptAt)),
    wakeAt: row.wakeAt === null ? null : new Date(String(row.wakeAt)),
    startedAt: row.startedAt === null ? null : new Date(String(row.startedAt)),
    completedAt: row.completedAt === null ? null : new Date(String(row.completedAt)),
    createdAt: new Date(String(row.createdAt)),
    updatedAt: new Date(String(row.updatedAt))
  };
}
