import {
  canConnect,
  claimRuns,
  heartbeat,
  reapExpiredLeases,
  releaseRun,
  runSchedulerTick,
  wakeStrandedRuns,
  type ClaimedRun,
  type Queryable,
} from "@tenaz/core";
import { randomUUID } from "node:crypto";
import type { Client } from "pg";
import { LeaseLostError, WorkerStoppingError } from "./errors.ts";
import { executeRun, type RunOutcome } from "./executor.ts";
import { silentLogger, type Logger } from "./logger.ts";
import type { TenazMetrics } from "./metrics.ts";
import type { Tracer } from "./tracing.ts";
import { WorkflowRegistry, type Workflow } from "./workflow.ts";

export interface WorkerOptions {
  readonly db: Queryable;
  readonly workflows: readonly Workflow<never, unknown>[];
  /** Defaults to "default". */
  readonly queue?: string;
  /** Opens the dedicated LISTEN connection. Without it the worker only polls. */
  readonly createListenClient?: (() => Client) | undefined;
  /** Runs executed at once. Defaults to 10. */
  readonly concurrency?: number;
  /** Defaults to 30 s. */
  readonly leaseMs?: number;
  /** Must be shorter than the lease. Defaults to a third of it. */
  readonly heartbeatMs?: number;
  /** Poll interval when no NOTIFY arrives. Defaults to 1 s, with jitter. */
  readonly pollMs?: number;
  /** How often this worker runs the reaper and the scheduler tick. Defaults to 5 s. */
  readonly reaperMs?: number;
  /** On stop, how long in-flight runs may take to finish before they are given back. Defaults to 10 s. */
  readonly shutdownGraceMs?: number;
  /** Retry delays longer than this release the lease and sleep in the database. Defaults to 5 s. */
  readonly longRetryDelayMs?: number;
  /** Fire due cron schedules (design 3.9). Defaults to true; safe on every worker at once. */
  readonly scheduler?: boolean;
  /** Where to count claims, outcomes, durations, lost leases and recoveries. */
  readonly metrics?: TenazMetrics;
  /** Gets a span per run execution and per step attempt (design 6.4). */
  readonly tracer?: Tracer;
  readonly logger?: Logger;
  readonly onRunFinished?: (event: RunFinished) => void;
  readonly workerId?: string;
}

export interface RunFinished {
  readonly runId: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  readonly outcome: RunOutcome;
  readonly durationMs: number;
}

interface Execution {
  readonly run: ClaimedRun;
  readonly controller: AbortController;
  /** Aborted when a heartbeat shows the run was asked to cancel. */
  readonly cancel: AbortController;
  readonly startedAt: number;
  lastHeartbeatAt: number;
  done: Promise<RunOutcome>;
}

type State = "idle" | "running" | "stopping" | "stopped";

/**
 * Claims runs from one queue and executes them (design 3.6, worker loop):
 * claim up to the free slots, then wait for a NOTIFY, the poll interval or a slot to free up.
 * Heartbeats every in-flight lease, aborts runs whose lease is gone, and runs the reaper.
 */
export class Worker {
  readonly id: string;
  readonly queue: string;

  readonly #db: Queryable;
  readonly #registry: WorkflowRegistry;
  readonly #createListenClient: (() => Client) | undefined;
  readonly #concurrency: number;
  readonly #leaseMs: number;
  readonly #heartbeatMs: number;
  readonly #pollMs: number;
  readonly #reaperMs: number;
  readonly #graceMs: number;
  readonly #longRetryDelayMs: number | undefined;
  readonly #scheduler: boolean;
  readonly #metrics: TenazMetrics | undefined;
  readonly #tracer: Tracer | undefined;
  readonly #logger: Logger;
  readonly #onRunFinished: ((event: RunFinished) => void) | undefined;

  readonly #executions = new Map<string, Execution>();
  readonly #stopRequested = Promise.withResolvers<void>();
  readonly #stopped = Promise.withResolvers<void>();
  #state: State = "idle";
  #wakeFlag = false;
  #wakeWaiter: (() => void) | undefined;
  #listener: Client | undefined;
  #heartbeatTimer: NodeJS.Timeout | undefined;
  #reaperTimer: NodeJS.Timeout | undefined;
  #heartbeatInFlight: Promise<void> | undefined;
  #reapInFlight: Promise<void> | undefined;
  #claimFailures = 0;

  constructor(options: WorkerOptions) {
    if (options.workflows.length === 0) throw new TypeError("A worker needs at least one workflow");
    this.#registry = new WorkflowRegistry(options.workflows);
    this.#concurrency = options.concurrency ?? 10;
    if (!Number.isInteger(this.#concurrency) || this.#concurrency < 1) {
      throw new TypeError("Worker concurrency must be a positive integer");
    }
    this.#leaseMs = options.leaseMs ?? 30_000;
    this.#heartbeatMs = options.heartbeatMs ?? Math.floor(this.#leaseMs / 3);
    if (!(this.#leaseMs > 0)) throw new TypeError("The lease must be positive");
    if (!(this.#heartbeatMs > 0 && this.#heartbeatMs < this.#leaseMs)) {
      throw new TypeError("The heartbeat interval must be positive and shorter than the lease");
    }
    this.#pollMs = options.pollMs ?? 1_000;
    this.#reaperMs = options.reaperMs ?? 5_000;
    this.#graceMs = options.shutdownGraceMs ?? 10_000;
    this.#longRetryDelayMs = options.longRetryDelayMs;
    this.#scheduler = options.scheduler ?? true;
    this.#metrics = options.metrics;
    this.#tracer = options.tracer;
    this.queue = options.queue ?? "default";
    this.id = options.workerId ?? randomUUID();
    this.#db = options.db;
    this.#createListenClient = options.createListenClient;
    this.#logger = options.logger ?? silentLogger;
    this.#onRunFinished = options.onRunFinished;
  }

  /** Runs executing right now. */
  get inFlight(): number {
    return this.#executions.size;
  }

  /** True while the LISTEN connection is up. */
  get listening(): boolean {
    return this.#listener !== undefined;
  }

  get state(): State {
    return this.#state;
  }

  /** Runs until stop() is called. Resolves once shutdown is complete. */
  async run(): Promise<void> {
    if (this.#state !== "idle") throw new Error("A worker runs only once; create a new one");
    this.#state = "running";
    this.#logger.info("worker started", { workerId: this.id, queue: this.queue, workflows: this.#registry.refs() });

    const listening = this.#createListenClient ? this.#listen(this.#createListenClient) : Promise.resolve();
    this.#heartbeatTimer = setInterval(() => this.#startHeartbeat(), this.#heartbeatMs);
    this.#reaperTimer = setInterval(() => this.#startReap(), this.#reaperMs);
    this.#startReap();

    try {
      while (this.#state === "running") {
        await this.#claim();
        if (this.#state !== "running") break;
        const backoff = Math.min(this.#pollMs * 2 ** this.#claimFailures, 30_000);
        await this.#waitForWork(this.#claimFailures > 0 ? backoff : jitter(this.#pollMs));
      }
    } finally {
      await this.#shutdown();
      await listening;
      this.#state = "stopped";
      this.#logger.info("worker stopped", { workerId: this.id });
      this.#stopped.resolve();
    }
  }

  /** Stops claiming, waits for in-flight runs up to the grace period, and gives the rest back. */
  stop(): Promise<void> {
    if (this.#state === "idle") {
      this.#state = "stopped";
      this.#stopped.resolve();
    } else if (this.#state === "running") {
      this.#state = "stopping";
      this.#stopRequested.resolve();
      this.#wake();
    }
    return this.#stopped.promise;
  }

  async #claim(): Promise<void> {
    const free = this.#concurrency - this.#executions.size;
    if (free <= 0) return;
    let runs: ClaimedRun[];
    const claimStarted = performance.now();
    try {
      runs = await claimRuns(this.#db, {
        queue: this.queue,
        limit: free,
        workerId: this.id,
        leaseMs: this.#leaseMs,
        workflows: this.#registry.refs(),
      });
      this.#claimFailures = 0;
      this.#metrics?.claimLatency.observe((performance.now() - claimStarted) / 1_000);
    } catch (error) {
      this.#claimFailures++;
      this.#logger.warn("claim failed; backing off", { workerId: this.id, error, failures: this.#claimFailures });
      return;
    }
    for (const run of runs) this.#launch(run);
  }

  #launch(run: ClaimedRun): void {
    const now = Date.now();
    const execution: Execution = {
      run,
      controller: new AbortController(),
      cancel: new AbortController(),
      startedAt: now,
      lastHeartbeatAt: now,
      done: Promise.resolve<RunOutcome>("abandoned"),
    };
    this.#executions.set(run.id, execution);
    execution.done = executeRun(
      run,
      {
        db: this.#db,
        workerId: this.id,
        registry: this.#registry,
        logger: this.#logger,
        tracer: this.#tracer,
        ...(this.#longRetryDelayMs === undefined ? {} : { longRetryDelayMs: this.#longRetryDelayMs }),
      },
      execution.controller.signal,
      execution.cancel.signal,
    )
      .catch((error: unknown): RunOutcome => {
        this.#logger.error("run execution crashed", { runId: run.id, error });
        return "abandoned";
      })
      .then((outcome) => {
        this.#executions.delete(run.id);
        this.#reportFinished(execution, outcome);
        this.#wake();
        return outcome;
      });
  }

  #reportFinished(execution: Execution, outcome: RunOutcome): void {
    this.#metrics?.runsFinished.inc({ outcome });
    this.#metrics?.runDuration.observe((Date.now() - execution.startedAt) / 1_000);
    if (outcome === "lease_lost") this.#metrics?.leaseLost.inc();
    if (!this.#onRunFinished) return;
    try {
      this.#onRunFinished({
        runId: execution.run.id,
        workflowName: execution.run.workflowName,
        workflowVersion: execution.run.workflowVersion,
        outcome,
        durationMs: Date.now() - execution.startedAt,
      });
    } catch (error) {
      this.#logger.warn("onRunFinished threw", { error });
    }
  }

  #startHeartbeat(): void {
    this.#heartbeatInFlight ??= this.#heartbeat().finally(() => {
      this.#heartbeatInFlight = undefined;
    });
  }

  async #heartbeat(): Promise<void> {
    const live = [...this.#executions.values()].filter((e) => !e.controller.signal.aborted);
    try {
      if (live.length === 0) return;
      const alive = await heartbeat(this.#db, {
        runs: live.map((e) => ({ runId: e.run.id, fencingToken: e.run.fencingToken })),
        leaseMs: this.#leaseMs,
      });
      const now = Date.now();
      const owned = new Set(alive.map((a) => a.runId));
      const cancelRequested = new Set(alive.filter((a) => a.cancelRequested).map((a) => a.runId));
      for (const execution of live) {
        if (owned.has(execution.run.id)) {
          execution.lastHeartbeatAt = now;
          if (cancelRequested.has(execution.run.id)) execution.cancel.abort();
        } else if (this.#executions.get(execution.run.id) === execution) {
          execution.controller.abort(new LeaseLostError(execution.run.id, "heartbeat"));
        }
      }
    } catch (error) {
      this.#metrics?.heartbeatFailures.inc();
      this.#logger.warn("heartbeat failed", { workerId: this.id, error, runs: live.length });
    } finally {
      this.#fenceStaleRuns();
    }
  }

  /** A run that could not heartbeat for a whole lease may already belong to another worker: stop it here. */
  #fenceStaleRuns(): void {
    const now = Date.now();
    for (const execution of this.#executions.values()) {
      if (!execution.controller.signal.aborted && now - execution.lastHeartbeatAt > this.#leaseMs) {
        execution.controller.abort(new LeaseLostError(execution.run.id, "no heartbeat within the lease"));
      }
    }
  }

  #startReap(): void {
    if (this.#state !== "running") return;
    this.#reapInFlight ??= this.#reap().finally(() => {
      this.#reapInFlight = undefined;
    });
  }

  async #reap(): Promise<void> {
    try {
      const reaped = await reapExpiredLeases(this.#db);
      if (reaped.length > 0) this.#metrics?.recoveries.inc({}, reaped.length);
      if (reaped.length > 0) {
        this.#logger.info("recovered runs with expired leases", { count: reaped.length });
        this.#wake();
      }
    } catch (error) {
      this.#logger.warn("reaper failed", { error });
    }
    try {
      const woken = await wakeStrandedRuns(this.#db);
      if (woken.length > 0) this.#logger.warn("woke runs whose wake-up was lost", { count: woken.length });
    } catch (error) {
      this.#logger.warn("repair sweep failed", { error });
    }
    if (!this.#scheduler || !canConnect(this.#db)) return;
    try {
      const fired = await runSchedulerTick(this.#db);
      if (fired.length > 0) this.#logger.info("fired schedules", { count: fired.length });
    } catch (error) {
      this.#logger.warn("scheduler tick failed", { error });
    }
  }

  async #listen(createClient: () => Client): Promise<void> {
    let failures = 0;
    while (this.#state === "running") {
      const client = createClient();
      const closed = Promise.withResolvers<void>();
      client.on("error", (error) => {
        this.#logger.debug("LISTEN connection error", { error });
        closed.resolve();
      });
      client.on("end", () => closed.resolve());
      client.on("notification", (message) => {
        if (message.channel === "tenaz_runs" && message.payload === this.queue) this.#wake();
      });
      try {
        await client.connect();
        await client.query("listen tenaz_runs");
        this.#listener = client;
        failures = 0;
        this.#wake(); // anything announced while we were not listening was missed: look now
        await Promise.race([closed.promise, this.#stopRequested.promise]);
      } catch (error) {
        failures++;
        this.#logger.warn("could not LISTEN; polling until it reconnects", { error });
      } finally {
        this.#listener = undefined;
        await client.end().catch(() => {});
      }
      if (this.#state === "running") await this.#sleep(Math.min(250 * 2 ** failures, 10_000));
    }
  }

  #wake(): void {
    if (this.#wakeWaiter) this.#wakeWaiter();
    else this.#wakeFlag = true;
  }

  #waitForWork(ms: number): Promise<void> {
    if (this.#wakeFlag) {
      this.#wakeFlag = false;
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      const done = () => {
        clearTimeout(timer);
        this.#wakeWaiter = undefined;
        this.#wakeFlag = false;
        resolve();
      };
      const timer = setTimeout(done, ms);
      this.#wakeWaiter = done;
    });
  }

  #sleep(ms: number): Promise<void> {
    return new Promise((resolve) => {
      const timer = setTimeout(resolve, ms);
      void this.#stopRequested.promise.then(() => {
        clearTimeout(timer);
        resolve();
      });
    });
  }

  async #shutdown(): Promise<void> {
    const inFlight = () => [...this.#executions.values()];
    if (inFlight().length > 0) {
      await settleWithin(inFlight().map((e) => e.done), this.#graceMs);
    }

    const remaining = inFlight();
    for (const execution of remaining) execution.controller.abort(new WorkerStoppingError());
    await Promise.all(
      remaining.map((execution) =>
        releaseRun(this.#db, { runId: execution.run.id, fencingToken: execution.run.fencingToken, workerId: this.id }).catch(
          (error: unknown) => {
            this.#logger.warn("could not give a run back; its lease will expire", { runId: execution.run.id, error });
            return false;
          },
        ),
      ),
    );
    if (remaining.length > 0) await settleWithin(remaining.map((e) => e.done), 2_000);

    clearInterval(this.#heartbeatTimer);
    clearInterval(this.#reaperTimer);
    await Promise.all([this.#heartbeatInFlight, this.#reapInFlight]);
  }
}

function jitter(ms: number): number {
  return Math.round(ms * (0.8 + Math.random() * 0.4));
}

async function settleWithin(promises: readonly Promise<unknown>[], ms: number): Promise<void> {
  let timer: NodeJS.Timeout | undefined;
  await Promise.race([
    Promise.allSettled(promises),
    new Promise((resolve) => {
      timer = setTimeout(resolve, ms);
    }),
  ]);
  clearTimeout(timer);
}
