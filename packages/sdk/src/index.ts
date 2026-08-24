import type {
  DurationInput,
  RetryPolicy,
  WorkflowDefinition,
  WorkflowStep
} from "@durable-engine/core";

export * from "./builder.js";
export * from "./client.js";
export * from "./retry.js";
export * from "./schema.js";

export function step(
  name: string,
  run: WorkflowStep["run"],
  retryPolicy?: RetryPolicy
): WorkflowStep {
  return { name, run, ...(retryPolicy === undefined ? {} : { retryPolicy }) };
}

export function dagStep(
  name: string,
  dependencies: readonly string[],
  run: WorkflowStep["run"],
  retryPolicy?: RetryPolicy
): WorkflowStep {
  return { ...step(name, run, retryPolicy), dependsOn: [...dependencies] };
}

export function workflow(
  name: string,
  version: number,
  steps: readonly WorkflowStep[]
): WorkflowDefinition {
  return { name, version, steps };
}

export function sleepStep(name: string, duration: DurationInput): WorkflowStep {
  return step(name, (_input, context) => context.sleep(duration));
}

export function waitForEventStep(name: string, eventName: string): WorkflowStep {
  return step(name, (_input, context) => context.waitForEvent(eventName));
}
