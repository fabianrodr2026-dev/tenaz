import { migrate } from "@tenaz/migrations";
import { defineWorkflow, silentLogger, Tenaz } from "@tenaz/sdk";
import { createDatabase, databaseUrl, dropDatabase, repoMigrationsDir, uniqueDatabaseName } from "@tenaz/testkit/databases";
import { startTestServer, type TestServer } from "@tenaz/testkit/server";
import pg from "pg";

export interface BenchOptions {
  /** Runs to push through. Defaults to 1,000. */
  readonly runs?: number;
  /** In-process workers. Defaults to 4. */
  readonly workers?: number;
  /** Runs each worker executes at once. Defaults to 20. */
  readonly concurrency?: number;
  /** ctx.step calls per run; each run also does one ctx.tx. Defaults to 3. */
  readonly steps?: number;
  /** Use this server instead of starting one. */
  readonly adminUrl?: string;
}

export interface BenchReport {
  readonly settings: Required<Omit<BenchOptions, "adminUrl">>;
  readonly startedAt: string;
  readonly completed: number;
  readonly failed: number;
  /** From the first start to the last run finishing. */
  readonly durationMs: number;
  readonly runsPerSecond: number;
  /** Steps and transactional steps saved per second. */
  readonly stepsPerSecond: number;
  readonly enqueuePerSecond: number;
  /** Time from a run's start to its finish. */
  readonly latencyMs: { readonly p50: number; readonly p95: number; readonly p99: number; readonly max: number };
  readonly claimLatencyMs: { readonly mean: number; readonly count: number };
}

const QUEUE = "bench";

/** Pushes a batch of runs through workers on a fresh database and measures throughput and latency. */
export async function runBench(options: BenchOptions = {}): Promise<BenchReport> {
  const settings = { runs: options.runs ?? 1_000, workers: options.workers ?? 4, concurrency: options.concurrency ?? 20, steps: options.steps ?? 3 };
  for (const [name, value] of Object.entries(settings)) {
    if (!Number.isInteger(value) || value < 1) throw new TypeError(`${name} must be a positive whole number`);
  }

  const server: TestServer = options.adminUrl ? { adminUrl: options.adminUrl, stop: () => Promise.resolve() } : await startTestServer({ embedded: true, durable: true }); // fsync on: real commit costs
  const dbName = uniqueDatabaseName("bench");
  let tenaz: Tenaz | undefined;
  try {
    await createDatabase(server.adminUrl, { name: dbName });
    const url = databaseUrl(server.adminUrl, dbName);
    const migrator = new pg.Client({ connectionString: url });
    await migrator.connect();
    try {
      await migrate(migrator, { dir: repoMigrationsDir });
    } finally {
      await migrator.end();
    }

    tenaz = new Tenaz({ connectionString: url, tenant: "bench", poolSize: settings.workers * settings.concurrency + 10, logger: silentLogger });
    const workflow = defineWorkflow({ name: "bench.noop", version: "1" }, async (ctx, input: { n: number }) => {
      let total = input.n;
      for (let i = 1; i <= settings.steps; i++) total += await ctx.step(`step-${i}`, () => i);
      return ctx.tx("save", async (sql) => {
        await sql.query("select 1");
        return total;
      });
    });
    for (let i = 0; i < settings.workers; i++) {
      void tenaz.worker({ queue: QUEUE, workflows: [workflow], concurrency: settings.concurrency, pollMs: 100 }).run();
    }

    const startedAt = new Date();
    const t0 = performance.now();
    for (let first = 0; first < settings.runs; first += 50) {
      const batch = Array.from({ length: Math.min(50, settings.runs - first) }, (_, i) => tenaz!.start(workflow, { n: first + i }, { queue: QUEUE }));
      await Promise.all(batch);
    }
    const enqueueMs = performance.now() - t0;

    const deadline = Date.now() + 10 * 60_000;
    for (;;) {
      const { rows } = await tenaz.pool.query<{ done: number }>(
        "select count(*)::int as done from tenaz.runs where status in ('succeeded', 'failed', 'cancelled')",
      );
      if ((rows[0]?.done ?? 0) >= settings.runs) break;
      if (Date.now() > deadline) throw new Error("the benchmark runs did not finish within 10 minutes");
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
    const durationMs = performance.now() - t0;

    const stats = (
      await tenaz.pool.query<{ completed: number; failed: number; p50: number; p95: number; p99: number; max: number }>(
        `select count(*) filter (where status = 'succeeded')::int as completed,
                count(*) filter (where status = 'failed')::int as failed,
                percentile_cont(0.50) within group (order by extract(epoch from finished_at - created_at) * 1000) as p50,
                percentile_cont(0.95) within group (order by extract(epoch from finished_at - created_at) * 1000) as p95,
                percentile_cont(0.99) within group (order by extract(epoch from finished_at - created_at) * 1000) as p99,
                max(extract(epoch from finished_at - created_at) * 1000)::float8 as max
         from tenaz.runs where workflow_name = 'bench.noop'`,
      )
    ).rows[0]!;
    const metrics = await tenaz.metrics();
    const sample = (name: string) => Number(metrics.split("\n").find((line) => line.startsWith(`${name} `))?.split(" ")[1] ?? 0);
    const claimCount = sample("tenaz_claim_latency_seconds_count");

    const round = (value: number) => Math.round(value * 10) / 10;
    const runsPerSecond = (stats.completed / durationMs) * 1_000;
    return {
      settings,
      startedAt: startedAt.toISOString(),
      completed: stats.completed,
      failed: stats.failed,
      durationMs: round(durationMs),
      runsPerSecond,
      stepsPerSecond: runsPerSecond * (settings.steps + 1),
      enqueuePerSecond: (settings.runs / enqueueMs) * 1_000,
      latencyMs: { p50: round(stats.p50), p95: round(stats.p95), p99: round(stats.p99), max: round(stats.max) },
      claimLatencyMs: { mean: claimCount > 0 ? round((sample("tenaz_claim_latency_seconds_sum") / claimCount) * 1_000) : 0, count: claimCount },
    };
  } finally {
    await tenaz?.close();
    await dropDatabase(server.adminUrl, dbName).catch(() => {});
    await server.stop();
  }
}
