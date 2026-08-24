import { sleepCommandBrand, type DurationInput, type SleepCommand } from "./types.js";

const UNIT_MS = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 } as const;
const MAX_DURATION_MS = 365 * UNIT_MS.d;

export function parseDuration(duration: DurationInput): number {
  const milliseconds = typeof duration === "number"
    ? duration
    : (() => {
        const match = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/.exec(duration);
        if (!match) throw new Error(`Invalid duration: ${duration}`);
        const value = Number(match[1]);
        const unit = match[2] as keyof typeof UNIT_MS;
        return value * UNIT_MS[unit];
      })();
  if (!Number.isFinite(milliseconds) || milliseconds < 1 || milliseconds > MAX_DURATION_MS) {
    throw new Error("Sleep duration must be between 1ms and 365 days");
  }
  return Math.round(milliseconds);
}

export function sleepCommand(duration: DurationInput): SleepCommand {
  return { [sleepCommandBrand]: true, durationMs: parseDuration(duration) };
}

export function isSleepCommand(value: unknown): value is SleepCommand {
  return Boolean(
    value &&
    typeof value === "object" &&
    (value as Record<PropertyKey, unknown>)[sleepCommandBrand] === true &&
    typeof (value as Record<string, unknown>).durationMs === "number"
  );
}
