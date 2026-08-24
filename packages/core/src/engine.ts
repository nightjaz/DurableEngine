import { randomUUID } from "node:crypto";
import { NotFoundError, SimulatedWorkerCrash, ValidationError } from "./errors.js";
import { isSleepCommand, sleepCommand } from "./timers.js";
import { isWaitForEventCommand, waitForEventCommand } from "./events.js";
import type {
  EngineOptions,
  ExecuteNextOptions,
  ExecuteNextResult,
  ExecutionStore,
  JsonValue,
  StepResult,
  PublishEventCommand,
  StartExecutionCommand,
  WorkflowDefinition,
  WorkflowExecutionRecord
} from "./types.js";

export class DurableEngine {
  private readonly definitions = new Map<string, WorkflowDefinition>();

  constructor(
    private readonly store: ExecutionStore,
    definitions: readonly WorkflowDefinition[],
    private readonly options: EngineOptions = {}
  ) {
    for (const definition of definitions) {
      this.validateDefinition(definition);
      this.definitions.set(this.definitionKey(definition.name, definition.version), definition);
    }
  }

  async initialize(): Promise<void> {
    for (const definition of this.definitions.values()) {
      await this.store.registerDefinition(definition);
    }
  }

  async start(command: StartExecutionCommand): Promise<WorkflowExecutionRecord> {
    const definition = this.resolveDefinition(command.workflowName, command.version);
    const input = definition.inputSchema
      ? this.parseSchema(definition.inputSchema, command.input, `${definition.name} input`)
      : command.input;
    const execution = await this.store.startExecution({ ...command, input });
    this.emitLog({
      event: "workflow.start_resolved",
      workflow_id: execution.id,
      status: execution.status
    });
    return execution;
  }

  getExecution(id: string): Promise<WorkflowExecutionRecord | null> {
    return this.store.getExecution(id);
  }

  listSteps(executionId: string) {
    return this.store.listSteps(executionId);
  }

  listHistory(executionId: string, afterId: string | null = null, limit = 100) {
    if (!Number.isInteger(limit) || limit < 1 || limit > 200) {
      throw new Error("limit must be an integer between 1 and 200");
    }
    if (afterId !== null && !/^\d+$/.test(afterId)) {
      throw new Error("afterId must be a non-negative event id");
    }
    return this.store.listWorkflowEvents(executionId, afterId, limit);
  }

  getObservabilitySnapshot() {
    return this.store.getObservabilitySnapshot();
  }

  listWorkflowDefinitions(limit = 100) {
    this.validateReadLimit(limit);
    return this.store.listWorkflowDefinitions(limit);
  }

  listExecutions(options: import("./types.js").ExecutionListOptions = { limit: 100 }) {
    this.validateReadLimit(options.limit);
    const statuses: import("./types.js").WorkflowStatus[] = [
      "PENDING", "RUNNING", "WAITING", "COMPLETED", "FAILED", "CANCELLED"
    ];
    if (options.status !== undefined && !statuses.includes(options.status)) {
      throw new Error(`Unknown workflow status ${options.status}`);
    }
    if (options.workflowName !== undefined && (!options.workflowName.trim() || options.workflowName.length > 128)) {
      throw new Error("workflowName must contain between 1 and 128 characters");
    }
    return this.store.listExecutions(options);
  }

  listExecutorActivity(limit = 100) {
    this.validateReadLimit(limit);
    return this.store.listExecutorActivity(limit);
  }

  listDispatchableExecutionIds(limit = 100) {
    if (!Number.isInteger(limit) || limit < 1 || limit > 1_000) {
      throw new Error("limit must be an integer between 1 and 1000");
    }
    return this.store.listDispatchableExecutionIds(limit);
  }

  recoverExpiredLeases(limit = 100): Promise<number> {
    return this.store.recoverExpiredLeases(limit);
  }

  promoteDueRetries(limit = 100, now?: Date): Promise<number> {
    return this.store.promoteDueRetries(limit, now);
  }

  wakeDueTimers(limit = 100, now?: Date): Promise<number> {
    return this.store.wakeDueTimers(limit, now);
  }

  async publishEvent(command: PublishEventCommand) {
    const event = await this.store.publishExternalEvent(command);
    this.emitLog({
      event: event.reused ? "external_event.reused" : "external_event.published",
      workflow_id: event.workflowExecutionId,
      ...(event.consumedByStepExecutionId === null ? {} : { step_id: event.consumedByStepExecutionId }),
      status: event.consumedAt === null ? "BUFFERED" : "CONSUMED"
    });
    return event;
  }

  async executeNext(executionId: string, options: ExecuteNextOptions = {}): Promise<ExecuteNextResult> {
    const claimed = await this.store.claimNextStep({
      executionId,
      workerId: options.workerId ?? `engine-${randomUUID()}`,
      leaseDurationMs: options.leaseDurationMs ?? 30_000
    });
    if (!claimed) {
      const execution = await this.store.getExecution(executionId);
      if (!execution) throw new NotFoundError(`Execution ${executionId} does not exist`);
      return { execution, step: null, executed: false };
    }

    await this.notifyBoundary("AFTER_CLAIM", claimed);

    const definition = this.definitions.get(
      this.definitionKey(claimed.definitionName, claimed.definitionVersion)
    );
    const handler = definition?.steps.find((step) => step.name === claimed.stepName);

    if (!handler) {
      const message = `No handler registered for ${claimed.definitionName}@${claimed.definitionVersion}/${claimed.stepName}`;
      const execution = await this.store.failStep(
        claimed.id,
        claimed.leaseToken,
        this.errorPayload(new Error(message))
      );
      const step = (await this.store.listSteps(executionId)).find((s) => s.id === claimed.id) ?? null;
      this.emitStepLog(execution, step, claimed.attempt);
      return { execution, step, executed: true };
    }

    const heartbeatInterval = setInterval(() => {
      void this.store
        .heartbeatStep(claimed.id, claimed.leaseToken, options.leaseDurationMs ?? 30_000)
        .catch(() => undefined);
    }, Math.max(250, Math.floor((options.leaseDurationMs ?? 30_000) / 3)));
    heartbeatInterval.unref();

    let output: StepResult;
    try {
      output = await handler.run(claimed.input, {
        workflowExecutionId: claimed.workflowExecutionId,
        stepExecutionId: claimed.id,
        stepName: claimed.stepName,
        attempt: claimed.attempt,
        idempotencyKey: claimed.idempotencyKey,
        recordEffect: (effectName, payload) =>
          this.store.recordStepEffect(claimed.id, claimed.leaseToken, effectName, payload),
        sleep: (duration) => sleepCommand(duration),
        waitForEvent: (eventName) => waitForEventCommand(eventName)
      });
      const finalStep = definition !== undefined && this.terminalStepNames(definition).includes(claimed.stepName);
      if (
        finalStep && definition?.outputSchema &&
        !isSleepCommand(output) && !isWaitForEventCommand(output)
      ) {
        output = this.parseSchema(definition.outputSchema, output, `${definition.name} output`);
      }
      await this.notifyBoundary("AFTER_HANDLER", claimed);
    } catch (error) {
      if (error instanceof SimulatedWorkerCrash) throw error;
      const execution = await this.store.failStep(
        claimed.id,
        claimed.leaseToken,
        this.errorPayload(error)
      );
      const step = (await this.store.listSteps(executionId)).find((item) => item.id === claimed.id) ?? null;
      this.emitStepLog(execution, step, claimed.attempt);
      return { execution, step, executed: true };
    } finally {
      clearInterval(heartbeatInterval);
    }

    const execution = isSleepCommand(output)
      ? await this.store.scheduleStepTimer(claimed.id, claimed.leaseToken, output.durationMs)
      : isWaitForEventCommand(output)
        ? await this.store.waitStepForEvent(claimed.id, claimed.leaseToken, output.eventName)
        : await this.store.completeStep(claimed.id, claimed.leaseToken, output);
    await this.notifyBoundary("AFTER_COMMIT", claimed);
    const step = (await this.store.listSteps(executionId)).find((item) => item.id === claimed.id) ?? null;
    this.emitStepLog(execution, step, claimed.attempt);
    return { execution, step, executed: true };
  }

  private validateDefinition(definition: WorkflowDefinition): void {
    if (!definition.name.trim()) throw new Error("Workflow name cannot be empty");
    if (!Number.isInteger(definition.version) || definition.version < 1) {
      throw new Error(`Workflow ${definition.name} must have a positive integer version`);
    }
    if (definition.steps.length === 0) throw new Error(`Workflow ${definition.name} has no steps`);
    if (definition.inputSchema && !definition.inputSchema.id.trim()) {
      throw new Error(`Workflow ${definition.name} input schema must have a stable id`);
    }
    if (definition.outputSchema && !definition.outputSchema.id.trim()) {
      throw new Error(`Workflow ${definition.name} output schema must have a stable id`);
    }
    if (definition.definitionFingerprint !== undefined && !definition.definitionFingerprint.trim()) {
      throw new Error(`Workflow ${definition.name} definition fingerprint cannot be empty`);
    }
    const names = new Set<string>();
    for (const step of definition.steps) {
      if (!step.name.trim()) throw new Error(`Workflow ${definition.name} contains an unnamed step`);
      if (step.name.length > 128) throw new Error(`Workflow ${definition.name} step names cannot exceed 128 characters`);
      if (names.has(step.name)) throw new Error(`Duplicate step name ${step.name}`);
      names.add(step.name);
      if (step.retryPolicy) this.validateRetryPolicy(definition.name, step.name, step.retryPolicy);
    }
    const explicitCount = definition.steps.filter((step) => step.dependsOn !== undefined).length;
    if (explicitCount !== 0 && explicitCount !== definition.steps.length) {
      throw new Error(`Workflow ${definition.name} cannot mix explicit DAG dependencies with implicit sequential steps`);
    }
    if (explicitCount === definition.steps.length) {
      const indegree = new Map(definition.steps.map((step) => [step.name, 0]));
      const successors = new Map(definition.steps.map((step) => [step.name, [] as string[]]));
      for (const step of definition.steps) {
        const dependencies = step.dependsOn ?? [];
        const unique = new Set<string>();
        for (const dependency of dependencies) {
          if (!dependency.trim()) throw new Error(`${definition.name}/${step.name} contains an empty dependency`);
          if (!names.has(dependency)) throw new Error(`${definition.name}/${step.name} depends on unknown step ${dependency}`);
          if (dependency === step.name) throw new Error(`${definition.name}/${step.name} cannot depend on itself`);
          if (unique.has(dependency)) throw new Error(`${definition.name}/${step.name} repeats dependency ${dependency}`);
          unique.add(dependency);
          successors.get(dependency)?.push(step.name);
        }
        indegree.set(step.name, unique.size);
      }
      const ready = definition.steps.filter((step) => indegree.get(step.name) === 0).map((step) => step.name);
      let visited = 0;
      for (let index = 0; index < ready.length; index += 1) {
        const name = ready[index]!;
        visited += 1;
        for (const successor of successors.get(name) ?? []) {
          const remaining = (indegree.get(successor) ?? 0) - 1;
          indegree.set(successor, remaining);
          if (remaining === 0) ready.push(successor);
        }
      }
      if (visited !== definition.steps.length) throw new Error(`Workflow ${definition.name} contains a dependency cycle`);
      if (definition.outputSchema && this.terminalStepNames(definition).length !== 1) {
        throw new Error(`Workflow ${definition.name} with an output schema must have exactly one terminal step`);
      }
    }
  }

  private terminalStepNames(definition: WorkflowDefinition): string[] {
    if (definition.steps.every((step) => step.dependsOn === undefined)) {
      return [definition.steps.at(-1)!.name];
    }
    const dependencies = new Set(definition.steps.flatMap((step) => [...(step.dependsOn ?? [])]));
    return definition.steps.filter((step) => !dependencies.has(step.name)).map((step) => step.name);
  }

  private validateReadLimit(limit: number): void {
    if (!Number.isInteger(limit) || limit < 1 || limit > 200) {
      throw new Error("limit must be an integer between 1 and 200");
    }
  }

  private validateRetryPolicy(
    workflowName: string,
    stepName: string,
    policy: import("./types.js").RetryPolicy
  ): void {
    if (!Number.isInteger(policy.maxAttempts) || policy.maxAttempts < 1 || policy.maxAttempts > 100) {
      throw new Error(`${workflowName}/${stepName} maxAttempts must be an integer between 1 and 100`);
    }
    if (!Number.isInteger(policy.initialDelayMs) || policy.initialDelayMs < 0) {
      throw new Error(`${workflowName}/${stepName} initialDelayMs must be a non-negative integer`);
    }
    if (!Number.isFinite(policy.multiplier) || policy.multiplier < 1) {
      throw new Error(`${workflowName}/${stepName} multiplier must be at least 1`);
    }
    if (!Number.isInteger(policy.maxDelayMs) || policy.maxDelayMs < policy.initialDelayMs) {
      throw new Error(`${workflowName}/${stepName} maxDelayMs must be an integer >= initialDelayMs`);
    }
    if (policy.retryableErrorNames?.some((name) => !name.trim())) {
      throw new Error(`${workflowName}/${stepName} retryableErrorNames cannot contain empty names`);
    }
  }

  private definitionKey(name: string, version: number): string {
    return `${name}@${version}`;
  }

  private resolveDefinition(name: string, version?: number): WorkflowDefinition {
    if (version !== undefined) {
      const definition = this.definitions.get(this.definitionKey(name, version));
      if (!definition) throw new NotFoundError(`Workflow ${name}@${version} does not exist`);
      return definition;
    }
    const matches = [...this.definitions.values()]
      .filter((definition) => definition.name === name)
      .sort((left, right) => right.version - left.version);
    if (!matches[0]) throw new NotFoundError(`Workflow ${name} does not exist`);
    return matches[0];
  }

  private parseSchema(
    schema: import("./types.js").RuntimeJsonSchema,
    value: JsonValue,
    label: string
  ): JsonValue {
    try {
      return schema.parse(value);
    } catch (error) {
      throw new ValidationError(
        `${label} validation failed: ${error instanceof Error ? error.message : String(error)}`
      );
    }
  }

  private async notifyBoundary(
    boundary: "AFTER_CLAIM" | "AFTER_HANDLER" | "AFTER_COMMIT",
    claimed: import("./types.js").ClaimedStep
  ): Promise<void> {
    await this.options.onExecutionBoundary?.({
      boundary,
      workflowExecutionId: claimed.workflowExecutionId,
      stepExecutionId: claimed.id,
      stepName: claimed.stepName,
      attempt: claimed.attempt,
      leaseToken: claimed.leaseToken
    });
  }

  private errorPayload(error: unknown): JsonValue {
    if (error instanceof Error) {
      return { name: error.name, message: error.message };
    }
    return { name: "UnknownError", message: String(error) };
  }

  private emitStepLog(
    execution: WorkflowExecutionRecord,
    step: import("./types.js").StepExecutionRecord | null,
    attempt: number
  ): void {
    this.emitLog({
      event: "step.transition",
      workflow_id: execution.id,
      ...(step === null ? {} : { step_id: step.id, status: step.status }),
      attempt
    });
  }

  private emitLog(record: Omit<import("./types.js").StructuredLogRecord, "timestamp">): void {
    try {
      this.options.logger?.log({ ...record, timestamp: new Date().toISOString() });
    } catch {
      // Observability failures must never alter durable execution semantics.
    }
  }
}
