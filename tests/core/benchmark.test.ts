import { benchmarkProfiles, resolveProfile } from "../../benchmarks/config.js";
import { percentile, selectFailureOrdinals, summarizeLatency } from "../../benchmarks/statistics.js";
import { describe, expect, it } from "vitest";

describe("benchmark reproducibility helpers", () => {
  it("calculates nearest-rank latency percentiles", () => {
    const values = Array.from({ length: 100 }, (_, index) => index + 1);
    expect(percentile(values, 0.5)).toBe(50);
    expect(percentile(values, 0.95)).toBe(95);
    expect(percentile(values, 0.99)).toBe(99);
    expect(summarizeLatency([3, 1, 2])).toMatchObject({
      count: 3,
      minimumMs: 1,
      averageMs: 2,
      p50Ms: 2,
      maximumMs: 3
    });
  });

  it("selects an exact deterministic failure population", () => {
    const first = selectFailureOrdinals(1_000, 0.05, 42);
    const second = selectFailureOrdinals(1_000, 0.05, 42);
    expect(first.size).toBe(50);
    expect([...first]).toEqual([...second]);
    expect([...selectFailureOrdinals(1_000, 0, 42)]).toEqual([]);
  });

  it("keeps the requested scale points in the full profile", () => {
    expect(resolveProfile("full")).toBe(benchmarkProfiles.full);
    expect(benchmarkProfiles.full.workerMatrix).toEqual([1, 10, 50, 100]);
    expect(benchmarkProfiles.full.volumeMatrix).toEqual([1_000, 10_000, 100_000]);
    expect(benchmarkProfiles.full.failureMatrix).toEqual([0, 0.01, 0.05, 0.2]);
    expect(() => resolveProfile("invented")).toThrow(/Unknown benchmark profile/);
  });
});
