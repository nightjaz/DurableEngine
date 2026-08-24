import type {
  DurationInput,
  JsonValue,
  RetryPolicy,
  StepContext,
  WorkflowDefinition,
  WorkflowStep
} from "@durable-engine/core";
import { parseDuration } from "@durable-engine/core";
import type { JsonSchema } from "./schema.js";

declare const typedInput: unique symbol;
declare const typedOutput: unique symbol;

export interface TypedWorkflowStep<I extends JsonValue, O extends JsonValue> extends WorkflowStep {
  readonly [typedInput]?: I;
  readonly [typedOutput]?: O;
}

export interface EventValue<P extends JsonValue = JsonValue> {
  [key: string]: JsonValue;
  name: string;
  payload: P;
}

export interface EventEnvelope<I extends JsonValue, P extends JsonValue = JsonValue> {
  [key: string]: JsonValue;
  previous: I;
  event: EventValue<P>;
}

export interface RunStepOptions {
  revision: string;
  retry?: RetryPolicy;
}

export function run<I extends JsonValue, O extends JsonValue>(
  name: string,
  handler: (input: I, context: StepContext) => Promise<O> | O,
  options: RunStepOptions
): TypedWorkflowStep<I, O> {
  const revision = options.revision;
  if (!revision.trim()) throw new Error(`${name} revision cannot be empty`);
  return {
    name,
    run: (input, context) => handler(input as I, context),
    ...(options.retry === undefined ? {} : { retryPolicy: options.retry }),
    definition: { kind: "run", revision }
  };
}

export function sleep<I extends JsonValue>(
  name: string,
  duration: DurationInput
): TypedWorkflowStep<I, I> {
  const durationMs = parseDuration(duration);
  return {
    name,
    run: (_input, context) => context.sleep(durationMs),
    definition: { kind: "sleep", configuration: { durationMs } }
  };
}

export function waitForEvent<
  I extends JsonValue,
  P extends JsonValue = JsonValue
>(name: string, eventName: string): TypedWorkflowStep<I, EventEnvelope<I, P>> {
  const normalized = eventName.trim();
  if (!normalized || normalized.length > 128) {
    throw new Error("eventName must contain between 1 and 128 characters");
  }
  return {
    name,
    run: (_input, context) => context.waitForEvent(normalized),
    definition: { kind: "event", configuration: { eventName: normalized } }
  };
}

type AnyTypedStep = TypedWorkflowStep<JsonValue, JsonValue>;
type InputOf<S> = S extends TypedWorkflowStep<infer I, JsonValue> ? I : never;
type OutputOf<S> = S extends TypedWorkflowStep<JsonValue, infer O> ? O : never;
type Last<T extends readonly unknown[]> = T extends readonly [...unknown[], infer L] ? L : never;

type ValidChain<T extends readonly AnyTypedStep[]> =
  T extends readonly [infer A extends AnyTypedStep, infer B extends AnyTypedStep, ...infer R extends AnyTypedStep[]]
    ? OutputOf<A> extends InputOf<B>
      ? readonly [A, ...ValidChain<readonly [B, ...R]>]
      : never
    : T;

export interface TypedWorkflowDefinition<I extends JsonValue, O extends JsonValue>
  extends WorkflowDefinition {
  inputSchema?: JsonSchema<I>;
  outputSchema?: JsonSchema<O>;
  definitionFingerprint: string;
}

export interface DefineWorkflowOptions<Steps extends readonly [AnyTypedStep, ...AnyTypedStep[]]> {
  name: string;
  version: number;
  steps: Steps & ValidChain<Steps>;
  inputSchema?: JsonSchema<InputOf<Steps[0]>>;
  outputSchema?: JsonSchema<OutputOf<Last<Steps>>>;
}

export function dependsOn<I extends JsonValue, O extends JsonValue>(
  step: TypedWorkflowStep<I, O>,
  dependencies: readonly string[]
): TypedWorkflowStep<I, O> {
  return { ...step, dependsOn: [...dependencies] };
}

export interface DefineDagWorkflowOptions<I extends JsonValue, O extends JsonValue> {
  name: string;
  version: number;
  steps: readonly [AnyTypedStep, ...AnyTypedStep[]];
  inputSchema?: JsonSchema<I>;
  outputSchema?: JsonSchema<O>;
}

export function defineDagWorkflow<I extends JsonValue = JsonValue, O extends JsonValue = JsonValue>(
  options: DefineDagWorkflowOptions<I, O>
): TypedWorkflowDefinition<I, O> {
  return buildDefinition(options) as TypedWorkflowDefinition<I, O>;
}

export function defineWorkflow<const Steps extends readonly [AnyTypedStep, ...AnyTypedStep[]]>(
  options: DefineWorkflowOptions<Steps>
): TypedWorkflowDefinition<InputOf<Steps[0]>, OutputOf<Last<Steps>>> {
  return buildDefinition(options) as TypedWorkflowDefinition<InputOf<Steps[0]>, OutputOf<Last<Steps>>>;
}

function buildDefinition(options: {
  name: string;
  version: number;
  steps: readonly AnyTypedStep[];
  inputSchema?: JsonSchema<JsonValue>;
  outputSchema?: JsonSchema<JsonValue>;
}): TypedWorkflowDefinition<JsonValue, JsonValue> {
  const descriptor = {
    name: options.name,
    version: options.version,
    inputSchema: options.inputSchema?.id ?? null,
    outputSchema: options.outputSchema?.id ?? null,
    steps: options.steps.map((step) => ({
      name: step.name,
      dependsOn: step.dependsOn === undefined ? null : [...step.dependsOn],
      definition: step.definition ?? null,
      retryPolicy: normalizedRetry(step.retryPolicy)
    }))
  };
  return {
    name: options.name,
    version: options.version,
    steps: options.steps,
    ...(options.inputSchema === undefined ? {} : { inputSchema: options.inputSchema }),
    ...(options.outputSchema === undefined ? {} : { outputSchema: options.outputSchema }),
    definitionFingerprint: canonicalJson(descriptor)
  };
}

function normalizedRetry(policy?: RetryPolicy) {
  return policy
    ? { ...policy, retryableErrorNames: [...(policy.retryableErrorNames ?? [])] }
    : {
        maxAttempts: 1,
        initialDelayMs: 0,
        multiplier: 1,
        maxDelayMs: 0,
        retryableErrorNames: []
      };
}

function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  const object = value as Record<string, unknown>;
  return `{${Object.keys(object).sort().map(
    (key) => `${JSON.stringify(key)}:${canonicalJson(object[key])}`
  ).join(",")}}`;
}
