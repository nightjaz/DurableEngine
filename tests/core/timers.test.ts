import { parseDuration, sleepCommand, sleepCommandBrand } from "@durable-engine/core";
import { describe, expect, it } from "vitest";

describe("durable timer duration parsing", () => {
  it("parses supported duration units deterministically", () => {
    expect(parseDuration("250ms")).toBe(250);
    expect(parseDuration("2s")).toBe(2_000);
    expect(parseDuration("1.5m")).toBe(90_000);
    expect(parseDuration("1h")).toBe(3_600_000);
    expect(parseDuration("2d")).toBe(172_800_000);
    expect(sleepCommand("1h")).toEqual({
      [sleepCommandBrand]: true,
      durationMs: 3_600_000
    });
  });

  it("rejects malformed, zero, and unbounded durations", () => {
    expect(() => parseDuration("later" as never)).toThrow("Invalid duration");
    expect(() => parseDuration(0)).toThrow("between 1ms and 365 days");
    expect(() => parseDuration("366d")).toThrow("between 1ms and 365 days");
  });
});
