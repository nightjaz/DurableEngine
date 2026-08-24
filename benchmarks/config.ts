export type BenchmarkProfileName = "smoke" | "standard" | "full";

export interface BenchmarkProfile {
  workerMatrix: readonly number[];
  workerMatrixTasks: number;
  volumeMatrix: readonly number[];
  volumeWorkers: number;
  failureMatrix: readonly number[];
  failureMatrixTasks: number;
  failureMatrixWorkers: number;
  schedulerTasks: number;
  schedulerWorkers: number;
}

export const benchmarkProfiles: Record<BenchmarkProfileName, BenchmarkProfile> = {
  smoke: {
    workerMatrix: [1, 10],
    workerMatrixTasks: 100,
    volumeMatrix: [100],
    volumeWorkers: 10,
    failureMatrix: [0, 0.05],
    failureMatrixTasks: 100,
    failureMatrixWorkers: 10,
    schedulerTasks: 100,
    schedulerWorkers: 2
  },
  standard: {
    workerMatrix: [1, 10, 50, 100],
    workerMatrixTasks: 1_000,
    volumeMatrix: [1_000, 10_000],
    volumeWorkers: 50,
    failureMatrix: [0, 0.01, 0.05, 0.2],
    failureMatrixTasks: 1_000,
    failureMatrixWorkers: 50,
    schedulerTasks: 1_000,
    schedulerWorkers: 10
  },
  full: {
    workerMatrix: [1, 10, 50, 100],
    workerMatrixTasks: 1_000,
    volumeMatrix: [1_000, 10_000, 100_000],
    volumeWorkers: 50,
    failureMatrix: [0, 0.01, 0.05, 0.2],
    failureMatrixTasks: 10_000,
    failureMatrixWorkers: 50,
    schedulerTasks: 10_000,
    schedulerWorkers: 10
  }
};

export function resolveProfile(name: string): BenchmarkProfile {
  if (!(name in benchmarkProfiles)) {
    throw new Error(`Unknown benchmark profile ${name}; expected smoke, standard, or full`);
  }
  return benchmarkProfiles[name as BenchmarkProfileName];
}
