export interface LatencySummary {
  count: number;
  minimumMs: number | null;
  averageMs: number | null;
  p50Ms: number | null;
  p95Ms: number | null;
  p99Ms: number | null;
  maximumMs: number | null;
}

export function percentile(sortedValues: readonly number[], quantile: number): number | null {
  if (sortedValues.length === 0) return null;
  if (quantile < 0 || quantile > 1) throw new Error("quantile must be between 0 and 1");
  const index = Math.ceil(quantile * sortedValues.length) - 1;
  return sortedValues[Math.max(0, index)] ?? null;
}

export function summarizeLatency(values: readonly number[]): LatencySummary {
  if (values.length === 0) {
    return {
      count: 0,
      minimumMs: null,
      averageMs: null,
      p50Ms: null,
      p95Ms: null,
      p99Ms: null,
      maximumMs: null
    };
  }
  const sorted = [...values].sort((left, right) => left - right);
  const rounded = (value: number | null) => value === null ? null : Math.round(value * 1_000) / 1_000;
  return {
    count: sorted.length,
    minimumMs: rounded(sorted[0] ?? null),
    averageMs: rounded(sorted.reduce((sum, value) => sum + value, 0) / sorted.length),
    p50Ms: rounded(percentile(sorted, 0.5)),
    p95Ms: rounded(percentile(sorted, 0.95)),
    p99Ms: rounded(percentile(sorted, 0.99)),
    maximumMs: rounded(sorted.at(-1) ?? null)
  };
}

function deterministicScore(ordinal: number, seed: number): number {
  let value = (ordinal + 1) ^ seed;
  value = Math.imul(value ^ (value >>> 16), 0x45d9f3b);
  value = Math.imul(value ^ (value >>> 16), 0x45d9f3b);
  return (value ^ (value >>> 16)) >>> 0;
}

/** Selects exactly round(total * rate) first-attempt ordinals. */
export function selectFailureOrdinals(total: number, rate: number, seed: number): ReadonlySet<number> {
  if (!Number.isInteger(total) || total < 0) throw new Error("total must be a non-negative integer");
  if (!Number.isFinite(rate) || rate < 0 || rate > 1) throw new Error("rate must be between 0 and 1");
  const count = Math.round(total * rate);
  const ranked = Array.from({ length: total }, (_, ordinal) => ({
    ordinal,
    score: deterministicScore(ordinal, seed)
  })).sort((left, right) => left.score - right.score || left.ordinal - right.ordinal);
  return new Set(ranked.slice(0, count).map(({ ordinal }) => ordinal));
}
