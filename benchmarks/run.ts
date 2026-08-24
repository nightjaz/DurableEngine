import { execFile } from "node:child_process";
import { mkdir, writeFile } from "node:fs/promises";
import { cpus, release, totalmem } from "node:os";
import { dirname, resolve } from "node:path";
import { performance } from "node:perf_hooks";
import process from "node:process";
import { promisify } from "node:util";
import type { WorkflowDefinition } from "@durable-engine/core";
import { migrate, Pool, PostgresExecutionStore } from "@durable-engine/postgres";
import { resolveProfile, type BenchmarkProfileName } from "./config.js";
import { selectFailureOrdinals, summarizeLatency, type LatencySummary } from "./statistics.js";

const execFileAsync = promisify(execFile);
const seed = 20_260_824;

interface DatabaseCounters {
  commits: number;
  rollbacks: number;
  blocksRead: number;
  blocksHit: number;
  tuplesReturned: number;
  tuplesFetched: number;
  tuplesInserted: number;
  tuplesUpdated: number;
  tuplesDeleted: number;
}

interface DatabaseObservation {
  counters: DatabaseCounters;
  applicationPoolActivePeak: number;
  applicationPoolOpenPeak: number;
  dockerCpu: {
    available: boolean;
    samples: number;
    averagePercent: number | null;
    maximumPercent: number | null;
    unavailableReason?: string;
  };
}

interface TaskScenarioResult {
  kind: "task-processing";
  label: string;
  configuration: { tasks: number; workers: number; injectedFailureRate: number; seed: number };
  setupDurationMs: number;
  measuredDurationMs: number;
  taskThroughputPerSecond: number;
  claimLatency: LatencySummary;
  recoveryLatency: LatencySummary;
  completedTasks: number;
  totalClaims: number;
  injectedWorkerFailures: number;
  duplicateExecutionFrequency: number;
  unexpectedDuplicateExecutions: number;
  database: DatabaseObservation;
}

interface SchedulerScenarioResult {
  kind: "retry-scheduler";
  label: string;
  configuration: { tasks: number; schedulerWorkers: number; batchSize: number };
  measuredDurationMs: number;
  schedulerThroughputPerSecond: number;
  schedulerCallLatency: LatencySummary;
  promotedTasks: number;
  duplicatePromotions: number;
  database: DatabaseObservation;
}

const databaseUrl = process.env.DATABASE_URL ?? (() => {
  throw new Error("DATABASE_URL is required");
})();

const args = process.argv.slice(2);
const valueAfter = (flag: string) => {
  const index = args.indexOf(flag);
  return index === -1 ? undefined : args[index + 1];
};
const profileName = (valueAfter("--profile") ?? "standard") as BenchmarkProfileName;
const outputPath = valueAfter("--output");
const profile = resolveProfile(profileName);
const maximumWorkers = Math.max(...profile.workerMatrix, profile.volumeWorkers, profile.failureMatrixWorkers, 1);
const pool = new Pool({ connectionString: databaseUrl, max: Math.min(90, maximumWorkers + 2) });
const store = new PostgresExecutionStore(pool);

function round(value: number): number {
  return Math.round(value * 1_000) / 1_000;
}

async function resetBenchmarkData(): Promise<void> {
  const database = await pool.query("SELECT current_database() AS name");
  const name = database.rows[0]?.name as string;
  const resetAllowed = process.env.BENCHMARK_ALLOW_SHARED_DATABASE_RESET === "1";
  if (!name.endsWith("_benchmark") && !resetAllowed) {
    throw new Error(
      `Refusing to reset database ${name}. Use a *_benchmark database or set BENCHMARK_ALLOW_SHARED_DATABASE_RESET=1.`
    );
  }
  await pool.query(
    `TRUNCATE external_events, workflow_events, step_effects, step_attempts,
     step_executions, workflow_executions, workflow_definitions CASCADE`
  );
}

async function databaseCounters(): Promise<DatabaseCounters> {
  const result = await pool.query(
    `SELECT xact_commit, xact_rollback, blks_read, blks_hit,
            tup_returned, tup_fetched, tup_inserted, tup_updated, tup_deleted
     FROM pg_stat_database WHERE datname = current_database()`
  );
  const row = result.rows[0];
  return {
    commits: Number(row.xact_commit),
    rollbacks: Number(row.xact_rollback),
    blocksRead: Number(row.blks_read),
    blocksHit: Number(row.blks_hit),
    tuplesReturned: Number(row.tup_returned),
    tuplesFetched: Number(row.tup_fetched),
    tuplesInserted: Number(row.tup_inserted),
    tuplesUpdated: Number(row.tup_updated),
    tuplesDeleted: Number(row.tup_deleted)
  };
}

async function settledDatabaseCounters(): Promise<DatabaseCounters> {
  // Each pooled backend owns local cumulative counters. Acquiring all open
  // connections at once guarantees that every session flushes before reading.
  const connectionCount = pool.totalCount;
  const clients = await Promise.all(
    Array.from({ length: connectionCount }, () => pool.connect())
  );
  try {
    await Promise.all(clients.map((client) => client.query("SELECT pg_stat_force_next_flush()")));
  } finally {
    for (const client of clients) client.release();
  }
  return databaseCounters();
}

function subtractCounters(after: DatabaseCounters, before: DatabaseCounters): DatabaseCounters {
  return Object.fromEntries(
    Object.keys(after).map((key) => [key, after[key as keyof DatabaseCounters] - before[key as keyof DatabaseCounters]])
  ) as unknown as DatabaseCounters;
}

class ScenarioMonitor {
  private applicationPoolActivePeak = 0;
  private applicationPoolOpenPeak = 0;
  private connectionTimer: NodeJS.Timeout | undefined;
  private dockerTimer: NodeJS.Timeout | undefined;
  private readonly dockerSamples: number[] = [];
  private dockerUnavailableReason: string | undefined;
  private dockerSampleInFlight: Promise<void> | undefined;
  private dockerContainer: string | undefined;

  async start(): Promise<void> {
    this.sampleConnections();
    this.connectionTimer = setInterval(() => this.sampleConnections(), 25);
    this.connectionTimer.unref();
    try {
      this.dockerContainer = process.env.BENCHMARK_DB_CONTAINER ||
        (await execFileAsync("docker", ["compose", "ps", "-q", "postgres"])).stdout.trim();
      if (!this.dockerContainer) throw new Error("Docker Compose postgres container was not found");
      this.sampleDockerCpu();
      this.dockerTimer = setInterval(() => this.sampleDockerCpu(), 500);
      this.dockerTimer.unref();
    } catch (error) {
      this.dockerUnavailableReason = error instanceof Error ? error.message : String(error);
    }
  }

  private sampleConnections(): void {
    this.applicationPoolActivePeak = Math.max(
      this.applicationPoolActivePeak,
      pool.totalCount - pool.idleCount
    );
    this.applicationPoolOpenPeak = Math.max(this.applicationPoolOpenPeak, pool.totalCount);
  }

  private sampleDockerCpu(): void {
    if (!this.dockerContainer || this.dockerSampleInFlight) return;
    this.dockerSampleInFlight = execFileAsync(
      "docker",
      ["stats", "--no-stream", "--format", "{{.CPUPerc}}", this.dockerContainer]
    ).then(({ stdout }) => {
      const value = Number.parseFloat(stdout.trim().replace("%", ""));
      if (Number.isFinite(value)) this.dockerSamples.push(value);
    }).catch((error: unknown) => {
      this.dockerUnavailableReason = error instanceof Error ? error.message : String(error);
    }).finally(() => {
      this.dockerSampleInFlight = undefined;
    });
  }

  async stop(before: DatabaseCounters): Promise<DatabaseObservation> {
    if (this.connectionTimer) clearInterval(this.connectionTimer);
    if (this.dockerTimer) clearInterval(this.dockerTimer);
    this.sampleConnections();
    await Promise.all([
      new Promise((resolve) => setTimeout(resolve, 30)),
      this.dockerSampleInFlight ?? Promise.resolve()
    ]);
    const after = await settledDatabaseCounters();
    return {
      counters: subtractCounters(after, before),
      applicationPoolActivePeak: this.applicationPoolActivePeak,
      applicationPoolOpenPeak: this.applicationPoolOpenPeak,
      dockerCpu: this.dockerSamples.length === 0 ? {
        available: false,
        samples: 0,
        averagePercent: null,
        maximumPercent: null,
        ...(this.dockerUnavailableReason ? { unavailableReason: this.dockerUnavailableReason } : {})
      } : {
        available: true,
        samples: this.dockerSamples.length,
        averagePercent: round(this.dockerSamples.reduce((sum, value) => sum + value, 0) / this.dockerSamples.length),
        maximumPercent: round(Math.max(...this.dockerSamples))
      }
    };
  }
}

async function registerSingleStepWorkflow(name: string, retry = false): Promise<void> {
  const definition: WorkflowDefinition = {
    name,
    version: 1,
    steps: [{
      name: "task",
      run: (input) => input,
      ...(retry ? {
        retryPolicy: { maxAttempts: 2, initialDelayMs: 0, multiplier: 1, maxDelayMs: 0, retryableErrorNames: [] }
      } : {})
    }]
  };
  await store.registerDefinition(definition);
}

async function prepareTasks(name: string, tasks: number, retry = false): Promise<number> {
  await resetBenchmarkData();
  const started = performance.now();
  await registerSingleStepWorkflow(name, retry);
  const startupConcurrency = 25;
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(tasks, startupConcurrency) }, async () => {
    while (true) {
      const ordinal = next++;
      if (ordinal >= tasks) return;
      await store.startExecution({ workflowName: name, input: { ordinal } });
    }
  }));
  return performance.now() - started;
}

async function runTaskScenario(
  label: string,
  tasks: number,
  workers: number,
  failureRate: number
): Promise<TaskScenarioResult> {
  const workflowName = `benchmark-${label.replace(/[^a-z0-9]+/gi, "-").toLowerCase()}`;
  const setupDurationMs = await prepareTasks(workflowName, tasks);
  const failureOrdinals = selectFailureOrdinals(tasks, failureRate, seed);
  const failedStepIds = new Set<string>();
  const claimCounts = new Map<string, number>();
  const claimLatencies: number[] = [];
  const recoveryLatencies: number[] = [];
  let initialClaimOrdinal = 0;
  let completed = 0;
  let totalClaims = 0;
  const before = await settledDatabaseCounters();
  const monitor = new ScenarioMonitor();
  await monitor.start();
  const measuredStarted = performance.now();

  await Promise.all(Array.from({ length: workers }, (_, worker) => (async () => {
    while (completed < tasks) {
      const claimStarted = performance.now();
      const claimed = await store.claimNextStep({ workerId: `benchmark-${worker}`, leaseDurationMs: 60_000 });
      const claimDuration = performance.now() - claimStarted;
      if (!claimed) {
        if (completed >= tasks) return;
        await new Promise((resolve) => setImmediate(resolve));
        continue;
      }
      claimLatencies.push(claimDuration);
      totalClaims += 1;
      claimCounts.set(claimed.id, (claimCounts.get(claimed.id) ?? 0) + 1);
      const ordinal = claimed.attempt === 1 ? initialClaimOrdinal++ : -1;
      if (claimed.attempt === 1 && failureOrdinals.has(ordinal)) {
        failedStepIds.add(claimed.id);
        await pool.query(
          "UPDATE step_executions SET lease_expires_at = clock_timestamp() - interval '1 millisecond' WHERE id = $1",
          [claimed.id]
        );
        const recoveryStarted = performance.now();
        const recovered = await store.recoverExpiredLeases(1);
        if (recovered > 0) recoveryLatencies.push(performance.now() - recoveryStarted);
        continue;
      }
      await store.completeStep(claimed.id, claimed.leaseToken, claimed.input);
      completed += 1;
    }
  })()));

  const measuredDurationMs = performance.now() - measuredStarted;
  const database = await monitor.stop(before);
  const duplicateStepIds = [...claimCounts.entries()].filter(([, count]) => count > 1).map(([id]) => id);
  const unexpectedDuplicateExecutions = duplicateStepIds.filter((id) => !failedStepIds.has(id)).length;
  return {
    kind: "task-processing",
    label,
    configuration: { tasks, workers, injectedFailureRate: failureRate, seed },
    setupDurationMs: round(setupDurationMs),
    measuredDurationMs: round(measuredDurationMs),
    taskThroughputPerSecond: round(tasks / (measuredDurationMs / 1_000)),
    claimLatency: summarizeLatency(claimLatencies),
    recoveryLatency: summarizeLatency(recoveryLatencies),
    completedTasks: completed,
    totalClaims,
    injectedWorkerFailures: failedStepIds.size,
    duplicateExecutionFrequency: round(duplicateStepIds.length / tasks),
    unexpectedDuplicateExecutions,
    database
  };
}

async function runSchedulerScenario(tasks: number, workers: number): Promise<SchedulerScenarioResult> {
  const batchSize = 100;
  await prepareTasks("benchmark-retry-scheduler", tasks, true);
  for (let ordinal = 0; ordinal < tasks; ordinal += 1) {
    const claimed = await store.claimNextStep({ workerId: "scheduler-setup", leaseDurationMs: 60_000 });
    if (!claimed) throw new Error(`Scheduler setup stopped after ${ordinal} tasks`);
    await store.failStep(claimed.id, claimed.leaseToken, { name: "Error", message: "benchmark retry" });
  }
  const before = await settledDatabaseCounters();
  const monitor = new ScenarioMonitor();
  const latencies: number[] = [];
  let promoted = 0;
  await monitor.start();
  const measuredStarted = performance.now();
  await Promise.all(Array.from({ length: workers }, async () => {
    while (promoted < tasks) {
      const started = performance.now();
      const count = await store.promoteDueRetries(batchSize, new Date(Date.now() + 1_000));
      latencies.push(performance.now() - started);
      promoted += count;
      if (count === 0) return;
    }
  }));
  const measuredDurationMs = performance.now() - measuredStarted;
  const duplicateRows = await pool.query(
    `SELECT count(*)::integer AS count FROM (
       SELECT step_execution_id FROM workflow_events
       WHERE event_type = 'STEP_READY'
       GROUP BY step_execution_id HAVING count(*) <> 2
     ) duplicates`
  );
  const database = await monitor.stop(before);
  return {
    kind: "retry-scheduler",
    label: "retry-scheduler",
    configuration: { tasks, schedulerWorkers: workers, batchSize },
    measuredDurationMs: round(measuredDurationMs),
    schedulerThroughputPerSecond: round(promoted / (measuredDurationMs / 1_000)),
    schedulerCallLatency: summarizeLatency(latencies),
    promotedTasks: promoted,
    duplicatePromotions: Number(duplicateRows.rows[0]?.count ?? 0),
    database
  };
}

async function main(): Promise<void> {
  await migrate(pool);
  const postgres = await pool.query("SHOW server_version");
  const postgresSettings = await pool.query(
    `SELECT current_setting('max_connections') AS max_connections,
            current_setting('shared_buffers') AS shared_buffers,
            current_setting('fsync') AS fsync,
            current_setting('synchronous_commit') AS synchronous_commit`
  );
  const scenarios: Array<TaskScenarioResult | SchedulerScenarioResult> = [];
  for (const workers of profile.workerMatrix) {
    process.stderr.write(`benchmark: workers=${workers}, tasks=${profile.workerMatrixTasks}, failures=0%\n`);
    scenarios.push(await runTaskScenario(`workers-${workers}`, profile.workerMatrixTasks, workers, 0));
  }
  for (const tasks of profile.volumeMatrix) {
    process.stderr.write(`benchmark: workers=${profile.volumeWorkers}, tasks=${tasks}, failures=0%\n`);
    scenarios.push(await runTaskScenario(`volume-${tasks}`, tasks, profile.volumeWorkers, 0));
  }
  for (const failureRate of profile.failureMatrix) {
    process.stderr.write(
      `benchmark: workers=${profile.failureMatrixWorkers}, tasks=${profile.failureMatrixTasks}, failures=${failureRate * 100}%\n`
    );
    scenarios.push(await runTaskScenario(
      `failures-${Math.round(failureRate * 100)}pct`,
      profile.failureMatrixTasks,
      profile.failureMatrixWorkers,
      failureRate
    ));
  }
  process.stderr.write(
    `benchmark: retry scheduler workers=${profile.schedulerWorkers}, tasks=${profile.schedulerTasks}\n`
  );
  scenarios.push(await runSchedulerScenario(profile.schedulerTasks, profile.schedulerWorkers));

  const report = {
    schemaVersion: 1,
    generatedAt: new Date().toISOString(),
    profile: profileName,
    environment: {
      platform: process.platform,
      platformRelease: release(),
      architecture: process.arch,
      cpuModel: cpus()[0]?.model ?? "unknown",
      logicalCpuCount: cpus().length,
      memoryBytes: totalmem(),
      nodeVersion: process.version,
      postgresVersion: postgres.rows[0]?.server_version,
      postgresSettings: postgresSettings.rows[0],
      benchmarkPoolMaximum: Math.min(90, maximumWorkers + 2),
      databaseUrlRedacted: new URL(databaseUrl).host + new URL(databaseUrl).pathname
    },
    scenarios
  };
  const json = `${JSON.stringify(report, null, 2)}\n`;
  if (outputPath) {
    const destination = resolve(outputPath);
    await mkdir(dirname(destination), { recursive: true });
    await writeFile(destination, json, "utf8");
  }
  process.stdout.write(json);
}

try {
  await main();
} finally {
  await pool.end();
}
