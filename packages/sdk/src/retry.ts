import { parseDuration, type DurationInput, type RetryPolicy } from "@durable-engine/core";

export interface ExponentialRetryOptions {
  maxAttempts: number;
  initialDelay: DurationInput;
  multiplier?: number;
  maxDelay: DurationInput;
  retryableErrorNames?: readonly string[];
}

export function exponentialRetry(options: ExponentialRetryOptions): RetryPolicy {
  return {
    maxAttempts: options.maxAttempts,
    initialDelayMs: parseDuration(options.initialDelay),
    multiplier: options.multiplier ?? 2,
    maxDelayMs: parseDuration(options.maxDelay),
    retryableErrorNames: [...(options.retryableErrorNames ?? [])]
  };
}

export function fixedRetry(
  maxAttempts: number,
  delay: DurationInput,
  retryableErrorNames: readonly string[] = []
): RetryPolicy {
  const delayMs = parseDuration(delay);
  return {
    maxAttempts,
    initialDelayMs: delayMs,
    multiplier: 1,
    maxDelayMs: delayMs,
    retryableErrorNames: [...retryableErrorNames]
  };
}
