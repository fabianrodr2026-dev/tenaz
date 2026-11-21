import {
  deleteSchedule,
  ensureTenant,
  getRun,
  getSchedule,
  listSchedules,
  queueHealth,
  requestCancel,
  retryRun,
  sendSignal,
  setSchedulePaused,
  startRun,
  upsertSchedule,
  type CancelResult,
  type RetryResult,
  type RunRecord,
  type ScheduleRecord,
  type SentSignal,
} from "@tenaz/core";
import pg from "pg";
import { RunFailedError, RunNotFoundError, TenazError, WaitTimeoutError } from "./errors.ts";
import { silentLogger, type Logger } from "./logger.ts";
import { TenazMetrics } from "./metrics.ts";
import { engineTimeoutConfig, type EngineTimeouts } from "./timeouts.ts";
import { Worker, type WorkerOptions } from "./worker.ts";
import type { Workflow } from "./workflow.ts";

export interface TenazOptions {
  /** Tenaz creates and owns a pool for this database. */
  readonly connectionString?: string;
  /** Or use the application's pool. Tenaz leaves it open on close(). */
  readonly pool?: pg.Pool;
  /** Size of the pool Tenaz creates. Defaults to 20. */
  readonly poolSize?: number;
  /** Runs are recorded under this tenant. Defaults to "default". */
  readonly tenant?: string;
  /** Idempotency keys are unique per namespace. Defaults to "default". */
  readonly namespace?: string;
  /**
   * Timeouts for the sessions of a pool Tenaz creates (design 7.1). Defaults: statements 60 s, idle in a
   * transaction 30 s, whole transactions 2 min. false leaves them off. For your own pool use engineTimeoutConfig().
   */
  readonly timeouts?: EngineTimeouts | false;
  readonly logger?: Logger;
}

export interface StartOptions {
  /** Starting again with the same key returns the first run instead of a new one. */
  readonly idempotencyKey?: string;
  /** Defaults to "default". */
  readonly queue?: string;
  /** Higher runs are claimed first. Defaults to 0. */
  readonly priority?: number;
  /** Saved with the run for tracing, e.g. { traceparent }: every execution, and every child run, gets it. */
  readonly traceContext?: Readonly<Record<string, string>>;
}

export interface WaitOptions {
  /** Defaults to waiting for ever. */
  readonly timeoutMs?: number;
  /** Defaults to 250 ms. */
  readonly pollMs?: number;
  readonly signal?: AbortSignal;
}

export interface RunHandle<O> {
  readonly id: string;
  /** False when the idempotency key already belonged to a run. */
  readonly created: boolean;
  /** Waits for the run to finish. Throws RunFailedError if it failed or was cancelled. */
  result(options?: WaitOptions): Promise<O>;
}

export interface ScheduleOptions {
  /** Five fields (minute first) or six (seconds first), e.g. "0 9 1 * *" for 09:00 on the 1st. */
  readonly cron: string;
  /** IANA time zone the pattern is read in, e.g. "America/Bogota". Defaults to UTC. */
  readonly timezone?: string;
  readonly queue?: string;
  readonly priority?: number;
  /** Leave out to keep an existing schedule's paused state. */
  readonly paused?: boolean;
}

export type ClientWorkerOptions = Omit<WorkerOptions, "db" | "createListenClient" | "logger"> & {
  readonly logger?: Logger;
  /** Set to false to poll without a LISTEN connection. */
  readonly listen?: boolean;
};

/** The entry point for an application: start runs, read them, wait for results, and run workers. */
export class Tenaz {
  readonly pool: pg.Pool;
  readonly tenant: string;
  readonly namespace: string;

  readonly #ownsPool: boolean;
  readonly #listenConfig: pg.ClientConfig;
  readonly #logger: Logger;
  readonly #workers = new Set<Worker>();
  readonly #metrics = new TenazMetrics();
  #tenantId: Promise<string> | undefined;
  #closed = false;

  constructor(options: TenazOptions) {
    if (options.pool) {
      this.pool = options.pool;
      this.#ownsPool = false;
      this.#listenConfig = options.pool.options;
    } else if (options.connectionString) {
      this.pool = new pg.Pool({
        connectionString: options.connectionString,
        max: options.poolSize ?? 20,
        ...(options.timeouts === false ? {} : engineTimeoutConfig(options.timeouts)),
      });
      this.#ownsPool = true;
      this.#listenConfig = { connectionString: options.connectionString };
    } else {
      throw new TypeError("Tenaz needs a connectionString or pool");
    }
    this.tenant = options.tenant ?? "default";
    this.namespace = options.namespace ?? "default";
    this.#logger = options.logger ?? silentLogger;
    if (this.#ownsPool) {
      // An idle client that errors (e.g. the server restarts) must not crash the process.
      this.pool.on("error", (error) => this.#logger.warn("idle database connection failed", { error }));
    }
  }

  async start<I, O>(workflow: Workflow<I, O>, input: I, options: StartOptions = {}): Promise<RunHandle<O>> {
    this.#assertOpen();
    const { id, created } = await startRun(this.pool, {
      tenantId: await this.#tenant(),
      namespace: this.namespace,
      queue: options.queue ?? "default",
      workflowName: workflow.name,
      workflowVersion: workflow.version,
      input,
      idempotencyKey: options.idempotencyKey ?? null,
      priority: options.priority ?? 0,
      traceContext: options.traceContext ?? null,
    });
    if (created) this.#metrics.runsStarted.inc();
    return { id, created, result: (wait) => this.result<O>(id, wait) };
  }

  getRun(runId: string): Promise<RunRecord | null> {
    return getRun(this.pool, runId);
  }

  /**
   * Sends a signal to a run (design 3.7). A run waiting for it with ctx.waitForEvent is woken. With a dedupKey,
   * sending the same signal again stores nothing new, e.g. when a webhook is delivered twice.
   */
  async signal(runId: string, name: string, payload: unknown = null, options: { readonly dedupKey?: string } = {}): Promise<SentSignal> {
    this.#assertOpen();
    const sent = await sendSignal(this.pool, { runId, name, payload, dedupKey: options.dedupKey ?? null });
    if (!sent) throw new RunNotFoundError(runId);
    return sent;
  }

  /**
   * Asks a run, and the children it waits for, to cancel (design 3.8). A worker throws CancelledError into the
   * workflow at its next step boundary; the run ends as cancelled. Does nothing for a finished run.
   */
  async cancel(runId: string, options: { readonly reason?: string } = {}): Promise<CancelResult> {
    this.#assertOpen();
    const result = await requestCancel(this.pool, { runId, reason: options.reason ?? null });
    if (!result) throw new RunNotFoundError(runId);
    return result;
  }

  /**
   * Creates or replaces a cron schedule (design 3.9). Workers start one run of `workflow` per slot, with the
   * idempotency key sched:<id>:<slot>.
   */
  async schedule<I, O>(name: string, workflow: Workflow<I, O>, input: I, options: ScheduleOptions): Promise<ScheduleRecord> {
    this.#assertOpen();
    return upsertSchedule(this.pool, {
      tenantId: await this.#tenant(),
      namespace: this.namespace,
      name,
      cron: options.cron,
      workflowName: workflow.name,
      workflowVersion: workflow.version,
      input,
      ...(options.timezone === undefined ? {} : { timezone: options.timezone }),
      ...(options.queue === undefined ? {} : { queue: options.queue }),
      ...(options.priority === undefined ? {} : { priority: options.priority }),
      ...(options.paused === undefined ? {} : { paused: options.paused }),
    });
  }

  async getSchedule(name: string): Promise<ScheduleRecord | null> {
    return getSchedule(this.pool, { tenantId: await this.#tenant(), namespace: this.namespace, name });
  }

  async listSchedules(): Promise<ScheduleRecord[]> {
    return listSchedules(this.pool, { tenantId: await this.#tenant(), namespace: this.namespace });
  }

  pauseSchedule(name: string): Promise<ScheduleRecord> {
    return this.#setPaused(name, true);
  }

  /** Resumes a paused schedule from the first slot after now; slots missed while paused do not fire. */
  resumeSchedule(name: string): Promise<ScheduleRecord> {
    return this.#setPaused(name, false);
  }

  /** Deletes a schedule. Runs it already started carry on. */
  async deleteSchedule(name: string): Promise<boolean> {
    this.#assertOpen();
    return deleteSchedule(this.pool, { tenantId: await this.#tenant(), namespace: this.namespace, name });
  }

  async #setPaused(name: string, paused: boolean): Promise<ScheduleRecord> {
    this.#assertOpen();
    const schedule = await setSchedulePaused(this.pool, { tenantId: await this.#tenant(), namespace: this.namespace, name, paused });
    if (!schedule) throw new TenazError(`There is no schedule called ${name}`);
    return schedule;
  }

  /**
   * Retries a failed run from its last checkpoint (design 3.8): the step that failed, and anything after it, runs
   * again; earlier steps replay. Does nothing for a run that has not failed.
   */
  async retry(runId: string): Promise<RetryResult> {
    this.#assertOpen();
    const result = await retryRun(this.pool, { runId });
    if (!result) throw new RunNotFoundError(runId);
    return result;
  }

  /** Waits for a run to finish and returns its output. */
  async result<O = unknown>(runId: string, options: WaitOptions = {}): Promise<O> {
    const timeoutMs = options.timeoutMs ?? Number.POSITIVE_INFINITY;
    const pollMs = options.pollMs ?? 250;
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      options.signal?.throwIfAborted();
      const run = await getRun(this.pool, runId);
      if (!run) throw new RunNotFoundError(runId);
      if (run.status === "succeeded") return run.output as O;
      if (run.status === "failed" || run.status === "cancelled") {
        throw new RunFailedError(runId, run.status, run.error ?? { name: "Error", message: "The run ended without an error" });
      }
      const remaining = deadline - Date.now();
      if (remaining <= 0) throw new WaitTimeoutError(runId, timeoutMs);
      await delay(Math.min(pollMs, remaining), options.signal);
    }
  }

  /** Creates a worker on this client's database. Call run() on it; close() stops it. */
  worker(options: ClientWorkerOptions): Worker {
    this.#assertOpen();
    const { listen = true, logger, ...rest } = options;
    const worker = new Worker({
      ...rest,
      db: this.pool,
      logger: logger ?? this.#logger,
      metrics: this.#metrics,
      createListenClient: listen ? () => new pg.Client(this.#listenConfig) : undefined,
    });
    this.#workers.add(worker);
    return worker;
  }

  /**
   * Metrics in the Prometheus text format (design 6.4): what this client's workers did, and the queues' health
   * read from the database. Serve it at /metrics.
   */
  async metrics(): Promise<string> {
    return this.#metrics.render(await queueHealth(this.pool));
  }

  /** Stops the workers this client created and closes the pool if Tenaz created it. */
  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    await Promise.all([...this.#workers].map((worker) => worker.stop()));
    if (this.#ownsPool) await this.pool.end();
  }

  #tenant(): Promise<string> {
    this.#tenantId ??= ensureTenant(this.pool, this.tenant).catch((error: unknown) => {
      this.#tenantId = undefined;
      throw error;
    });
    return this.#tenantId;
  }

  #assertOpen(): void {
    if (this.#closed) throw new TenazError("This Tenaz client is closed");
  }
}

function delay(ms: number, signal: AbortSignal | undefined): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason as Error);
      return;
    }
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason as Error);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}
