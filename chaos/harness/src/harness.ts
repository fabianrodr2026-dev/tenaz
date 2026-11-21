import { checkInvariants, type CheckReport } from "@tenaz/chaos-checker";
import {
  ACCOUNTS,
  cancellableWorkflow,
  CHAOS_SCHEMA_SQL,
  createWorkloads,
  randomFrom,
  signalWorkflow,
  sleepyWorkflow,
  startRecordingMock,
  tickWorkflow,
  transferWorkflow,
  type CancellableInput,
  type LinearInput,
  type SignalInput,
  type SleepyInput,
  type TransferInput,
} from "@tenaz/chaos-workloads";
import { migrate } from "@tenaz/migrations";
import { ensureTenant, queueHealth, setSchedulePaused, upsertSchedule, type QueueHealth } from "@tenaz/core";
import { Tenaz, type Workflow } from "@tenaz/sdk";
import { createDatabase, databaseUrl, dropDatabase, repoMigrationsDir, uniqueDatabaseName } from "@tenaz/testkit/databases";
import { startTestServer, type TestServer } from "@tenaz/testkit/server";
import pg from "pg";
import { FAULT_KINDS, planFaults, type FaultKind, type PlannedFault } from "./faults.ts";
import { sleep, WorkerProcess, type WorkerExit } from "./workers.ts";

export interface ChaosOptions {
  readonly seed: number;
  readonly workers?: number;
  readonly runs?: number;
  /** How long runs are started and faults injected. */
  readonly durationMs?: number;
  readonly faults?: readonly FaultKind[];
  readonly leaseMs?: number;
  readonly heartbeatMs?: number;
  /** After the faults stop, how long every run gets to reach a final state. */
  readonly settleTimeoutMs?: number;
  /** Use this server instead of starting one. PostgreSQL restarts are then skipped. */
  readonly adminUrl?: string;
  readonly keepDatabase?: boolean;
  readonly log?: (message: string) => void;
}

export interface FaultRecord extends PlannedFault {
  readonly startedAtMs: number;
  readonly skipped?: string;
}

export interface ChaosReport {
  readonly seed: number;
  readonly options: Required<Omit<ChaosOptions, "adminUrl" | "log" | "keepDatabase">> & { readonly ownServer: boolean };
  readonly startedAt: string;
  readonly finishedAt: string;
  readonly faults: FaultRecord[];
  readonly settled: boolean;
  readonly check: CheckReport;
  readonly unexpectedExits: { readonly worker: string; readonly exit: WorkerExit }[];
  /** Queue depth, dead rows and the oldest transaction once the runs settled. */
  readonly health: QueueHealth;
  /** History of the runs that broke an invariant, and the workers' last log lines. Only when something failed. */
  readonly evidence?: { readonly history: unknown[]; readonly workerLogs: Record<string, readonly string[]> };
}

const QUEUE = "chaos";

/**
 * One chaos run (design 4.2): start workers and workloads, inject faults drawn from the seed,
 * stop the faults, wait for every run to settle, then check the invariants.
 */
export async function runChaos(options: ChaosOptions): Promise<ChaosReport> {
  const settings = {
    seed: options.seed,
    workers: options.workers ?? 3,
    runs: options.runs ?? 60,
    durationMs: options.durationMs ?? 15_000,
    faults: options.faults ?? FAULT_KINDS,
    leaseMs: options.leaseMs ?? 1_000,
    heartbeatMs: options.heartbeatMs ?? 300,
    settleTimeoutMs: options.settleTimeoutMs ?? 60_000,
    ownServer: options.adminUrl === undefined,
  };
  const log = options.log ?? (() => {});
  const random = randomFrom(settings.seed);
  const startedAt = new Date();

  const server: TestServer = options.adminUrl
    ? { adminUrl: options.adminUrl, stop: () => Promise.resolve() }
    : await startTestServer({ embedded: true, durable: true });
  const dbName = uniqueDatabaseName(`chaos_${settings.seed}`);
  // 40-200 ms per call keeps runs in flight for about a second; a fifth of the calls fail once or twice first (I10).
  const mock = await startRecordingMock({
    delayMs: (key) => 40 + (hash(key) % 160),
    failFirst: (key) => (hash(key) % 5 === 0 ? 1 + (hash(key) % 2) : 0),
  });
  let pool: pg.Pool | undefined;
  const workers: WorkerProcess[] = [];

  try {
    await createDatabase(server.adminUrl, { name: dbName });
    const url = databaseUrl(server.adminUrl, dbName);
    const migrator = new pg.Client({ connectionString: url });
    await migrator.connect();
    try {
      await migrate(migrator, { dir: repoMigrationsDir });
      await migrator.query(CHAOS_SCHEMA_SQL);
    } finally {
      await migrator.end();
    }
    log(`database ${dbName} ready; mock at ${mock.url}`);

    pool = new pg.Pool({ connectionString: url, max: 6 });
    pool.on("error", () => {});
    const tenaz = new Tenaz({ pool, tenant: "chaos" });
    const workloads = createWorkloads({ mockUrl: mock.url }).workflows;
    const linear = workloads[0] as Workflow<LinearInput, unknown>;
    const parent = workloads.find((w) => w.name === "chaos.parent") as Workflow<LinearInput, unknown>;

    for (let i = 0; i < settings.workers; i++) {
      const worker = new WorkerProcess(`worker-${i}`, {
        DATABASE_URL: url,
        MOCK_URL: mock.url,
        QUEUE,
        LEASE_MS: String(settings.leaseMs),
        HEARTBEAT_MS: String(settings.heartbeatMs),
      });
      worker.start();
      workers.push(worker);
    }

    const plan = planFaults(settings.seed, {
      durationMs: settings.durationMs,
      workers: settings.workers,
      leaseMs: settings.leaseMs,
      kinds: settings.faults,
    });
    // 30% linear runs (ctx.step against the mock), 25% bank transfers (ctx.tx), 15% sleeps, 15% signals,
    // 10% parents that run a linear run as their child, 5% runs the harness cancels.
    const signals: Promise<unknown>[] = [];
    const runPlan = Array.from({ length: settings.runs }, (_, i) => {
      const atMs = Math.round(random.next() * settings.durationMs * 0.7);
      const idempotencyKey = `chaos:${settings.seed}:${i}`;
      const kind = random.next();
      if (kind < 0.05) {
        const input: CancellableInput = { id: i };
        const delayMs = random.int(0, 3_000);
        return {
          atMs,
          start: async () => {
            const handle = await tenaz.start(cancellableWorkflow, input, { queue: QUEUE, idempotencyKey });
            signals.push(sleep(delayMs).then(() => retry(() => tenaz.cancel(handle.id, { reason: "chaos" }))));
            return handle;
          },
        };
      }
      if (kind < 0.2) {
        const input: SignalInput = { value: random.int(1, 1_000) };
        const delayMs = random.int(0, 2_000);
        const sendTwice = random.next() < 0.3;
        return {
          atMs,
          start: async () => {
            const handle = await tenaz.start(signalWorkflow, input, { queue: QUEUE, idempotencyKey });
            // The signal comes later, sometimes twice with the same dedup key, like a webhook retried.
            const send = () => retry(() => tenaz.signal(handle.id, "go", input, { dedupKey: `go:${idempotencyKey}` }));
            signals.push(sleep(delayMs).then(send).then(() => (sendTwice ? send() : undefined)));
            return handle;
          },
        };
      }
      if (kind < 0.3) {
        const input: LinearInput = { steps: random.int(2, 5), seed: random.int(1, 1_000_000) };
        return { atMs, start: () => tenaz.start(parent, input, { queue: QUEUE, idempotencyKey }) };
      }
      if (kind < 0.45) {
        const input: SleepyInput = { value: random.int(1, 1_000), napMs: random.int(100, 1_500) };
        return { atMs, start: () => tenaz.start(sleepyWorkflow, input, { queue: QUEUE, idempotencyKey }) };
      }
      if (kind < 0.7) {
        const from = random.int(1, ACCOUNTS);
        const to = 1 + ((from + random.int(0, ACCOUNTS - 2)) % ACCOUNTS);
        const input: TransferInput = { from, to, amount: random.int(1, 50) };
        return { atMs, start: () => tenaz.start(transferWorkflow, input, { queue: QUEUE, idempotencyKey }) };
      }
      const input: LinearInput = { steps: random.int(2, 6), seed: random.int(1, 1_000_000) };
      return { atMs, start: () => tenaz.start(linear, input, { queue: QUEUE, idempotencyKey }) };
    }).sort((a, b) => a.atMs - b.atMs);

    const t0 = Date.now();
    const at = async (ms: number) => {
      const wait = t0 + ms - Date.now();
      if (wait > 0) await sleep(wait);
    };

    const accepted: string[] = [];
    const starting = (async () => {
      for (const run of runPlan) {
        await at(run.atMs);
        const handle = await retry(run.start);
        accepted.push(handle.id);
      }
    })();

    const records: FaultRecord[] = [];
    const recoveries: Promise<unknown>[] = [];
    const injecting = (async () => {
      for (const fault of plan) {
        await at(fault.atMs);
        const startedAtMs = Date.now() - t0;
        const worker = workers[fault.worker]!;
        let skipped: string | undefined;
        if (fault.kind === "kill") {
          if (worker.alive) {
            await worker.kill();
            recoveries.push(sleep(fault.durationMs).then(() => worker.start()));
          } else skipped = "worker already down";
        } else if (fault.kind === "pause") {
          if (worker.alive) recoveries.push(worker.pause(fault.durationMs));
          else skipped = "worker down";
        } else if (server.restart) {
          await server.restart();
        } else {
          skipped = "the harness does not own the server";
        }
        log(`${startedAtMs} ms: ${fault.kind}${fault.kind === "restart-postgres" ? "" : ` ${worker.name}`}${skipped ? ` (skipped: ${skipped})` : ""}`);
        records.push({ ...fault, startedAtMs, ...(skipped ? { skipped } : {}) });
      }
    })();

    // A schedule fires every second for the whole run (I8), and is paused before the runs settle.
    const tenantId = await retry(() => ensureTenant(pool!, "chaos"));
    {
      await retry(() =>
        upsertSchedule(pool!, {
          tenantId,
          namespace: "default",
          name: "chaos-every-second",
          cron: "* * * * * *",
          workflowName: tickWorkflow.name,
          workflowVersion: tickWorkflow.version,
          input: { n: settings.seed },
          queue: QUEUE,
        }),
      );
    }

    await Promise.all([starting, injecting]);
    {
      await retry(() => setSchedulePaused(pool!, { tenantId, namespace: "default", name: "chaos-every-second", paused: true }));
    }
    await Promise.all(signals);
    await at(settings.durationMs);
    await Promise.all(recoveries);
    for (const worker of workers) if (!worker.alive) worker.start();
    log("faults stopped; waiting for runs to settle");

    const settleDeadline = Date.now() + settings.settleTimeoutMs;
    let settled = false;
    while (Date.now() < settleDeadline) {
      const open = await retry(() =>
        pool!.query<{ n: number }>("select count(*)::int as n from tenaz.runs where status not in ('succeeded','failed','cancelled')"),
      );
      if (open.rows[0]?.n === 0) {
        settled = true;
        break;
      }
      await sleep(250);
    }

    const health = await retry(() => queueHealth(pool!));
    await Promise.all(workers.map((w) => w.stop()));
    const check = await checkInvariants({
      db: pool,
      deliveries: mock.deliveries,
      applied: mock.applied,
      acceptedRunIds: accepted,
    });
    log(`check: ${check.ok ? "ok" : `${check.violations.length} violations`}; ${JSON.stringify(check.stats)}`);

    const unexpectedExits = workers.flatMap((w) => w.exits.filter((e) => !e.expected).map((exit) => ({ worker: w.name, exit })));
    const failed = !check.ok || !settled;
    let evidence: ChaosReport["evidence"];
    if (failed) {
      const runIds = [...new Set(check.violations.map((v) => v.runId).filter((id): id is string => id !== undefined))].slice(0, 10);
      const history = await pool.query("select * from tenaz.history where run_id = any($1::uuid[]) order by run_id, id", [runIds]);
      evidence = { history: history.rows, workerLogs: Object.fromEntries(workers.map((w) => [w.name, w.logs])) };
    }

    return {
      seed: settings.seed,
      options: settings,
      startedAt: startedAt.toISOString(),
      finishedAt: new Date().toISOString(),
      faults: records,
      settled,
      check,
      unexpectedExits,
      health,
      ...(evidence ? { evidence } : {}),
    };
  } finally {
    await Promise.all(workers.map((w) => w.kill()));
    await pool?.end().catch(() => {});
    await mock.close();
    if (!options.keepDatabase) await dropDatabase(server.adminUrl, dbName).catch(() => {});
    await server.stop();
  }
}

/** Retries through a database restart. */
async function retry<T>(operation: () => Promise<T>, attempts = 60): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    try {
      return await operation();
    } catch (error) {
      if (attempt >= attempts) throw error;
      await sleep(250);
    }
  }
}

function hash(text: string): number {
  let h = 2166136261;
  for (let i = 0; i < text.length; i++) h = Math.imul(h ^ text.charCodeAt(i), 16777619);
  return h >>> 0;
}
