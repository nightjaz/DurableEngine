import type { DispatchBatchResult, ExecutionAdapter } from "./types.js";

interface DispatchSource {
  listDispatchableExecutionIds(limit: number): Promise<string[]>;
}

export class DispatchCoordinator {
  constructor(
    private readonly store: DispatchSource,
    private readonly adapter: ExecutionAdapter
  ) {}

  async dispatchReady(limit = 100): Promise<DispatchBatchResult> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 1_000) {
      throw new Error("limit must be an integer between 1 and 1000");
    }
    const executionIds = await this.store.listDispatchableExecutionIds(limit);
    const deliveries = await Promise.allSettled(
      executionIds.map((workflowExecutionId) => this.adapter.dispatch({ workflowExecutionId }))
    );
    const failedWorkflowExecutionIds = executionIds.filter(
      (_executionId, index) => deliveries[index]?.status === "rejected"
    );
    return {
      attempted: executionIds.length,
      delivered: executionIds.length - failedWorkflowExecutionIds.length,
      failed: failedWorkflowExecutionIds.length,
      failedWorkflowExecutionIds
    };
  }
}
