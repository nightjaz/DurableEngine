export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonValue[] | { [key: string]: JsonValue };

export type WorkflowStatus =
  | "PENDING"
  | "RUNNING"
  | "WAITING"
  | "COMPLETED"
  | "FAILED"
  | "CANCELLED";

export type StepStatus =
  | "PENDING"
  | "READY"
  | "RUNNING"
  | "WAITING"
  | "COMPLETED"
  | "FAILED"
  | "RETRY_SCHEDULED";

export interface StepContext {
  workflowExecutionId: string;
  stepExecutionId: string;
  stepName: string;
  attempt: number;
  idempotencyKey: string;
  recordEffect(effectName: string, payload: JsonValue): Promise<IdempotentEffectRecord>;
  sleep(duration: DurationInput): SleepCommand;
  waitForEvent(eventName: string): WaitForEventCommand;
}

export type DurationInput = number | `${number}${"ms" | "s" | "m" | "h" | "d"}`;

export const sleepCommandBrand: unique symbol = Symbol("durable-engine.sleep");

export interface SleepCommand {
  readonly [sleepCommandBrand]: true;
  readonly durationMs: number;
}

export const waitForEventCommandBrand: unique symbol = Symbol("durable-engine.wait-for-event");

export interface WaitForEventCommand {
  readonly [waitForEventCommandBrand]: true;
  readonly eventName: string;
}

export type StepResult = JsonValue | SleepCommand | WaitForEventCommand;

export interface PublishEventCommand {
  workflowExecutionId: string;
  eventName: string;
  payload: JsonValue;
  deduplicationKey: string;
}

export interface ExternalEventRecord {
  id: string;
  workflowExecutionId: string;
  eventName: string;
  payload: JsonValue;
  deduplicationKey: string;
  consumedByStepExecutionId: string | null;
  createdAt: Date;
  consumedAt: Date | null;
  reused: boolean;
}

export interface DispatchableTask {
  workflowExecutionId: string;
}

export interface ExecutionAdapter {
  dispatch(task: DispatchableTask): Promise<void>;
}

export interface DispatchBatchResult {
  attempted: number;
  delivered: number;
  failed: number;
  failedWorkflowExecutionIds: string[];
}

export interface WorkflowEventRecord {
  id: string;
  workflowExecutionId: string;
  stepExecutionId: string | null;
  eventType: string;
  payload: JsonValue;
  createdAt: Date;
}

export interface WorkflowHistoryPage {
  events: WorkflowEventRecord[];
  nextCursor: string | null;
}

export interface DurationMetricSummary {
  count: number;
  minimumMs: number | null;
  averageMs: number | null;
  p50Ms: number | null;
  p95Ms: number | null;
  p99Ms: number | null;
  maximumMs: number | null;
}

export interface ObservabilitySnapshot {
  collectedAt: Date;
  workflows: {
    active: number;
    waiting: number;
    completed: number;
    failed: number;
    byStatus: Record<WorkflowStatus, number>;
  };
  steps: {
    ready: number;
    running: number;
    waiting: number;
    retryScheduled: number;
    failed: number;
    byStatus: Record<StepStatus, number>;
  };
  attempts: {
    total: number;
    retries: number;
    failures: number;
    abandoned: number;
    expiredLeases: number;
  };
  durations: {
    execution: DurationMetricSummary;
    queue: DurationMetricSummary;
    attempt: DurationMetricSummary;
  };
}

export interface StructuredLogRecord {
  event: string;
  workflow_id: string;
  step_id?: string;
  attempt?: number;
  status?: string;
  timestamp: string;
}

export interface StructuredLogger {
  log(record: StructuredLogRecord): void;
}

export interface IdempotentEffectRecord {
  id: string;
  idempotencyKey: string;
  effectName: string;
  payload: JsonValue;
  createdAt: Date;
  reused: boolean;
}

export interface WorkflowStep {
  name: string;
  /**
   * Explicit predecessors for a DAG step. When one step declares this field,
   * every step in the workflow must declare it; roots use an empty array.
   * Omitting it on every step preserves the legacy sequential chain.
   */
  dependsOn?: readonly string[];
  run(input: JsonValue, context: StepContext): Promise<StepResult> | StepResult;
  retryPolicy?: RetryPolicy;
  definition?: StepDefinitionDescriptor;
}

export interface StepDefinitionDescriptor {
  kind: "run" | "sleep" | "event";
  revision?: string;
  configuration?: JsonValue;
}

export interface RuntimeJsonSchema {
  id: string;
  parse(value: JsonValue): JsonValue;
}

export interface RetryPolicy {
  maxAttempts: number;
  initialDelayMs: number;
  multiplier: number;
  maxDelayMs: number;
  /** Empty or omitted means every reported handler error is retryable. */
  retryableErrorNames?: readonly string[];
}

export interface WorkflowDefinition {
  name: string;
  version: number;
  steps: readonly WorkflowStep[];
  inputSchema?: RuntimeJsonSchema;
  outputSchema?: RuntimeJsonSchema;
  definitionFingerprint?: string;
}

export interface WorkflowExecutionRecord {
  id: string;
  definitionId: string;
  definitionName: string;
  definitionVersion: number;
  status: WorkflowStatus;
  input: JsonValue;
  output: JsonValue | null;
  idempotencyKey: string | null;
  createdAt: Date;
  updatedAt: Date;
  completedAt: Date | null;
}

export interface WorkflowDefinitionSummary {
  id: string;
  name: string;
  version: number;
  stepCount: number;
  executionCount: number;
  activeExecutionCount: number;
  failedExecutionCount: number;
  createdAt: Date;
  lastExecutionAt: Date | null;
}

export interface ExecutionListOptions {
  limit: number;
  status?: WorkflowStatus;
  workflowName?: string;
}

export interface ExecutorActivityRecord {
  workerId: string;
  totalAttempts: number;
  runningAttempts: number;
  succeededAttempts: number;
  failedAttempts: number;
  abandonedAttempts: number;
  averageAttemptDurationMs: number | null;
  lastClaimedAt: Date;
  lastFinishedAt: Date | null;
}

export interface StepExecutionRecord {
  id: string;
  workflowExecutionId: string;
  stepName: string;
  position: number;
  dependencies: readonly string[];
  status: StepStatus;
  attempt: number;
  input: JsonValue | null;
  output: JsonValue | null;
  error: JsonValue | null;
  idempotencyKey: string;
  maxAttempts: number;
  nextAttemptAt: Date | null;
  wakeAt: Date | null;
  startedAt: Date | null;
  completedAt: Date | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface ClaimedStep extends StepExecutionRecord {
  definitionName: string;
  definitionVersion: number;
  input: JsonValue;
  leaseOwner: string;
  leaseToken: string;
  leaseExpiresAt: Date;
}

export interface ClaimStepCommand {
  workerId: string;
  leaseDurationMs: number;
  executionId?: string;
}

export interface ExecuteNextOptions {
  workerId?: string;
  leaseDurationMs?: number;
}

export type ExecutionBoundary = "AFTER_CLAIM" | "AFTER_HANDLER" | "AFTER_COMMIT";

export interface ExecutionBoundaryContext {
  boundary: ExecutionBoundary;
  workflowExecutionId: string;
  stepExecutionId: string;
  stepName: string;
  attempt: number;
  leaseToken: string;
}

export interface EngineOptions {
  /** Test/diagnostic hook. Throw SimulatedWorkerCrash to model process death. */
  onExecutionBoundary?(context: ExecutionBoundaryContext): Promise<void> | void;
  logger?: StructuredLogger;
}

export interface StartExecutionCommand {
  workflowName: string;
  version?: number;
  input: JsonValue;
  idempotencyKey?: string;
}

export interface ExecutionStore {
  registerDefinition(definition: WorkflowDefinition): Promise<void>;
  startExecution(command: StartExecutionCommand): Promise<WorkflowExecutionRecord>;
  getExecution(id: string): Promise<WorkflowExecutionRecord | null>;
  listSteps(executionId: string): Promise<StepExecutionRecord[]>;
  listWorkflowEvents(executionId: string, afterId: string | null, limit: number): Promise<WorkflowHistoryPage>;
  getObservabilitySnapshot(): Promise<ObservabilitySnapshot>;
  listWorkflowDefinitions(limit: number): Promise<WorkflowDefinitionSummary[]>;
  listExecutions(options: ExecutionListOptions): Promise<WorkflowExecutionRecord[]>;
  listExecutorActivity(limit: number): Promise<ExecutorActivityRecord[]>;
  listDispatchableExecutionIds(limit: number): Promise<string[]>;
  claimNextStep(command: ClaimStepCommand): Promise<ClaimedStep | null>;
  heartbeatStep(stepId: string, leaseToken: string, leaseDurationMs: number): Promise<boolean>;
  completeStep(stepId: string, leaseToken: string, output: JsonValue): Promise<WorkflowExecutionRecord>;
  failStep(stepId: string, leaseToken: string, error: JsonValue): Promise<WorkflowExecutionRecord>;
  recoverExpiredLeases(limit: number): Promise<number>;
  promoteDueRetries(limit: number, now?: Date): Promise<number>;
  recordStepEffect(
    stepId: string,
    leaseToken: string,
    effectName: string,
    payload: JsonValue
  ): Promise<IdempotentEffectRecord>;
  scheduleStepTimer(
    stepId: string,
    leaseToken: string,
    durationMs: number
  ): Promise<WorkflowExecutionRecord>;
  wakeDueTimers(limit: number, now?: Date): Promise<number>;
  waitStepForEvent(
    stepId: string,
    leaseToken: string,
    eventName: string
  ): Promise<WorkflowExecutionRecord>;
  publishExternalEvent(command: PublishEventCommand): Promise<ExternalEventRecord>;
}

export interface ExecuteNextResult {
  execution: WorkflowExecutionRecord;
  step: StepExecutionRecord | null;
  executed: boolean;
}
