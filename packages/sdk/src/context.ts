import {
  canConnect,
  checkpoint,
  completeWait,
  decode,
  parseDuration,
  recordAttempt,
  runTransactionalStep,
  SerializationError,
  serializeError,
  startWait,
  suspendRun,
  type AttemptRecord,
  type Duration,
  type Queryable,
  type SerializedError,
  type StepKind,
  type StepRecord,
  type SuspendParams,
  type TxClient,
  type WaitKind,
} from "@tenaz/core";
import {
  EngineUnavailableError,
  LeaseLostError,
  NonDeterminismError,
  NonRetryableError,
  RunSuspendedError,
  StepError,
} from "./errors.ts";
import { backoffDelay, resolveRetryPolicy, type RetryOptions } from "./retry.ts";

export interface StepInfo {
  /** `<runId>:<seq>`. The same on every attempt and replay; send it to services that deduplicate. */
  readonly idempotencyKey: string;
  /** 1 for the first attempt. */
  readonly attempt: number;
  /** Aborted when this worker loses the run's lease or shuts down. */
  readonly signal: AbortSignal;
}

export type StepOptions = RetryOptions;

/** What a workflow function receives. Every call takes the next sequence number, in call order. */
export interface WorkflowContext {
  readonly runId: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  /**
   * Runs `fn` once and saves its result. On replay the saved result is returned and `fn` is skipped.
   * At-least-once: if the worker dies after `fn` and before the save, `fn` runs again with the same key.
   * Failed attempts are retried as `options` says; the last failure is thrown as a StepError.
   */
  step<T>(name: string, fn: (info: StepInfo) => T | Promise<T>, options?: StepOptions): Promise<Awaited<T>>;
  /**
   * Runs `fn` inside a database transaction together with its checkpoint (design 3.5): exactly-once.
   * Use the given `sql` handle for every statement that must happen once. Keep it short: the run row stays
   * locked until commit. Failed attempts are rolled back and retried as `options` says.
   */
  tx<T>(name: string, fn: (sql: TxClient, info: StepInfo) => T | Promise<T>, options?: StepOptions): Promise<Awaited<T>>;
  /**
   * A durable timer (design 3.7). The run gives up its lease while it sleeps and is woken by the database,
   * never before the time, possibly a little after. Takes ms or text like "30s", "2h".
   */
  sleep(name: string, duration: Duration): Promise<void>;
  /** Sleeps until a point in time. A time already past returns at once. */
  sleepUntil(name: string, at: Date): Promise<void>;
}

interface BlockedWait {
  readonly seq: number;
  readonly kind: WaitKind;
  readonly wakeAt: Date | null;
  readonly resolve: (value: unknown) => void;
  readonly reject: (error: Error) => void;
  timer?: NodeJS.Timeout;
}

export type ContextProblem =
  | { readonly kind: "lease_lost"; readonly error: LeaseLostError }
  | { readonly kind: "engine"; readonly error: EngineUnavailableError }
  | { readonly kind: "non_determinism"; readonly error: NonDeterminismError }
  | { readonly kind: "suspended"; readonly error: RunSuspendedError };

export interface RunContextOptions {
  readonly db: Queryable;
  readonly runId: string;
  readonly fencingToken: bigint;
  readonly workerId: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  readonly steps: readonly StepRecord[];
  /** Failed attempts per step, so retries carry on counting after a replay. */
  readonly attempts?: ReadonlyMap<number, AttemptRecord>;
  /** Retry delays longer than this release the lease and sleep in the database. Defaults to 5 s. */
  readonly longRetryDelayMs?: number;
  /** Aborted by the worker: its reason says whether the lease was lost or the worker is stopping. */
  readonly signal?: AbortSignal | undefined;
}

/** The replay engine for one execution of a run (design 3.6). */
export class RunContext implements WorkflowContext {
  readonly runId: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  readonly signal: AbortSignal;

  readonly #db: Queryable;
  readonly #fencingToken: bigint;
  readonly #workerId: string;
  readonly #saved: Map<number, StepRecord>;
  readonly #attempts: ReadonlyMap<number, AttemptRecord>;
  readonly #longRetryDelayMs: number;
  readonly #internal = new AbortController();
  #nextSeq = 1;
  #problem: ContextProblem | undefined;
  /** ctx operations in progress. The run only gives up its lease when none are and something is waiting. */
  #active = 0;
  readonly #waiting = new Set<BlockedWait>();
  #checkScheduled = false;
  #suspending = false;
  #closed = false;
  /** Database clock minus local clock, to set local timers for database wake times. */
  #clockOffsetMs = 0;

  constructor(options: RunContextOptions) {
    this.runId = options.runId;
    this.workflowName = options.workflowName;
    this.workflowVersion = options.workflowVersion;
    this.#db = options.db;
    this.#fencingToken = options.fencingToken;
    this.#workerId = options.workerId;
    this.#saved = new Map(options.steps.map((s) => [s.seq, s]));
    this.#attempts = options.attempts ?? new Map();
    this.#longRetryDelayMs = options.longRetryDelayMs ?? 5_000;
    this.signal = options.signal ? AbortSignal.any([options.signal, this.#internal.signal]) : this.#internal.signal;
  }

  /** Set once something makes the rest of this execution meaningless. */
  get problem(): ContextProblem | undefined {
    return this.#problem;
  }

  async step<T>(name: string, fn: (info: StepInfo) => T | Promise<T>, options?: StepOptions): Promise<Awaited<T>> {
    requireStepName(name);
    const seq = this.#nextSeq++;
    const saved = this.#replayed(seq, name, "step");
    if (saved?.status === "completed") return decode(saved.encodedOutput) as Awaited<T>;
    if (saved?.status === "failed") {
      throw new StepError(name, seq, saved.error ?? { name: "Error", message: "The step failed" });
    }

    return this.#execute<Awaited<T>>(seq, name, "step", options, async (attempt) => {
      let output: Awaited<T>;
      try {
        output = await untilAborted(
          Promise.resolve().then(() => fn({ idempotencyKey: `${this.runId}:${seq}`, attempt, signal: this.signal })),
          this.signal,
        );
      } catch (error) {
        return { ok: false, error };
      }
      this.#throwIfStopped();
      try {
        const written = await this.#engine(() =>
          checkpoint(this.#db, { ...this.#lease(), seq, name, kind: "step", status: "completed", output }),
        );
        if (!written) this.#leaseLost("checkpoint rejected");
        return { ok: true, encodedOutput: written.encodedOutput };
      } catch (error) {
        if (error instanceof SerializationError) return { ok: false, error };
        throw error;
      }
    });
  }

  async tx<T>(name: string, fn: (sql: TxClient, info: StepInfo) => T | Promise<T>, options?: StepOptions): Promise<Awaited<T>> {
    requireStepName(name);
    const seq = this.#nextSeq++;
    const saved = this.#replayed(seq, name, "tx");
    if (saved?.status === "completed") return decode(saved.encodedOutput) as Awaited<T>;
    if (saved?.status === "failed") {
      throw new StepError(name, seq, saved.error ?? { name: "Error", message: "The step failed" });
    }
    const db = this.#db;
    if (!canConnect(db)) throw new TypeError("ctx.tx needs a pg pool that can hand out a connection");

    return this.#execute<Awaited<T>>(seq, name, "tx", options, async (attempt) => {
      const info = { idempotencyKey: `${this.runId}:${seq}`, attempt, signal: this.signal };
      const outcome = await this.#engine(() =>
        runTransactionalStep(db, { ...this.#lease(), seq, name }, (sql) => fn(sql, info)),
      );
      if (outcome.kind === "lease_lost") this.#leaseLost("transaction guard rejected");
      if (outcome.kind === "failed") return { ok: false, error: outcome.error };
      return { ok: true, encodedOutput: outcome.encodedOutput };
    });
  }

  /**
   * The attempt loop shared by step and tx (design 3.8): count attempts across replays, record each failure,
   * wait with backoff (in memory, or asleep in the database for long delays), and save the final failure.
   */
  async #execute<T>(
    seq: number,
    name: string,
    kind: "step" | "tx",
    options: StepOptions | undefined,
    attemptOnce: (attempt: number) => Promise<{ ok: true; encodedOutput: unknown } | { ok: false; error: unknown }>,
  ): Promise<T> {
    return this.#tracked(() => this.#attemptLoop<T>(seq, name, kind, options, attemptOnce));
  }

  async #attemptLoop<T>(
    seq: number,
    name: string,
    kind: "step" | "tx",
    options: StepOptions | undefined,
    attemptOnce: (attempt: number) => Promise<{ ok: true; encodedOutput: unknown } | { ok: false; error: unknown }>,
  ): Promise<T> {
    const policy = resolveRetryPolicy(options);
    this.#throwIfStopped();
    const previous = this.#attempts.get(seq);
    // A worker died after recording the last allowed attempt but before saving the failure.
    if (previous && previous.attempts >= policy.maxAttempts) return this.#saveFailure(seq, name, kind, previous.lastError);

    for (let attempt = (previous?.attempts ?? 0) + 1; ; attempt++) {
      this.#throwIfStopped();
      const result = await attemptOnce(attempt);
      if (result.ok) return decode(result.encodedOutput) as T;

      this.#throwIfStopped();
      const failure = serializeError(result.error);
      await this.#recordAttempt(seq, failure);
      const permanent = result.error instanceof NonRetryableError || result.error instanceof SerializationError;
      if (permanent || attempt >= policy.maxAttempts) return this.#saveFailure(seq, name, kind, failure);
      const delay = backoffDelay(policy, attempt);
      if (delay > this.#longRetryDelayMs) await this.#suspend({ status: "sleeping", delayMs: delay, reason: "retry" });
      await sleep(delay, this.signal);
    }
  }

  async sleep(name: string, duration: Duration): Promise<void> {
    await this.#sleep(name, { delayMs: parseDuration(duration) });
  }

  async sleepUntil(name: string, at: Date): Promise<void> {
    if (!(at instanceof Date) || Number.isNaN(at.getTime())) throw new TypeError("sleepUntil needs a valid Date");
    await this.#sleep(name, { wakeAt: at });
  }

  /** A durable timer (design 3.7): a pending step with its wake time, completed once that time has passed. */
  async #sleep(name: string, timing: { delayMs: number } | { wakeAt: Date }): Promise<void> {
    requireStepName(name);
    const seq = this.#nextSeq++;
    const saved = this.#replayed(seq, name, "sleep");
    if (saved?.status === "completed") return;
    this.#throwIfStopped();

    const pending = await this.#tracked(async () => {
      let wakeAt: Date | null;
      let due: boolean;
      if (saved) {
        wakeAt = saved.wakeAt; // saved on the first execution, so replay never extends the sleep
        due = true;
      } else {
        const started = await this.#engine(() => startWait(this.#db, { ...this.#lease(), seq, name, kind: "sleep", ...timing }));
        if (!started) this.#leaseLost("wait rejected");
        this.#clockOffsetMs = started.dbNow.getTime() - Date.now();
        wakeAt = started.wakeAt;
        due = started.due;
      }
      if (due && (await this.#completeSleep(seq))) return null;
      return { wakeAt };
    });
    if (pending) await this.#block({ seq, kind: "sleep", wakeAt: pending.wakeAt });
  }

  async #completeSleep(seq: number): Promise<boolean> {
    const result = await this.#engine(() =>
      completeWait(this.#db, { ...this.#lease(), seq, output: undefined, onlyIfDue: true }),
    );
    if (result.status === "lease_lost") this.#leaseLost("wait completion rejected");
    this.#clockOffsetMs = result.dbNow.getTime() - Date.now();
    return result.status === "completed";
  }

  /** Counts an operation as in flight, and looks for a chance to suspend once nothing is. */
  async #tracked<R>(work: () => Promise<R>): Promise<R> {
    this.#active++;
    try {
      return await work();
    } finally {
      this.#active--;
      if (this.#active === 0 && this.#waiting.size > 0) this.#scheduleCheck();
    }
  }

  /** Parks a branch on a wait. It resolves in place (a sleep's timer), or rejects when the run suspends. */
  #block(spec: { seq: number; kind: WaitKind; wakeAt: Date | null }): Promise<unknown> {
    this.#throwIfStopped();
    const { promise, resolve, reject } = Promise.withResolvers<unknown>();
    promise.catch(() => {}); // a branch the workflow abandoned must not raise an unhandled rejection
    const wait: BlockedWait = { ...spec, resolve, reject };
    this.#waiting.add(wait);
    if (spec.kind === "sleep" && spec.wakeAt) this.#armTimer(wait, spec.wakeAt);
    if (this.#active === 0) this.#scheduleCheck();
    return promise;
  }

  /** While other branches keep the run busy, a sleep completes in place when its time comes. */
  #armTimer(wait: BlockedWait, wakeAt: Date): void {
    const delay = Math.max(0, wakeAt.getTime() - (Date.now() + this.#clockOffsetMs)) + 5;
    wait.timer = setTimeout(() => void this.#fireTimer(wait, wakeAt), delay);
  }

  async #fireTimer(wait: BlockedWait, wakeAt: Date): Promise<void> {
    if (this.#problem || this.#closed || this.#suspending || !this.#waiting.has(wait)) return;
    let completed: boolean;
    try {
      completed = await this.#tracked(() => this.#completeSleep(wait.seq));
    } catch (error) {
      this.#waiting.delete(wait);
      wait.reject(error instanceof Error ? error : new Error(String(error)));
      return;
    }
    if (completed) {
      this.#waiting.delete(wait);
      wait.resolve(undefined);
    } else {
      this.#armTimer(wait, wakeAt);
    }
  }

  /**
   * Runs after the current microtasks, so branches that just got a result have had the chance to start their
   * next operation. Only when every branch is blocked does the run give up its lease.
   */
  #scheduleCheck(): void {
    if (this.#checkScheduled) return;
    this.#checkScheduled = true;
    setImmediate(() => {
      this.#checkScheduled = false;
      void this.#suspendIfBlocked();
    });
  }

  async #suspendIfBlocked(): Promise<void> {
    if (this.#problem || this.#closed || this.#suspending || this.#active > 0 || this.#waiting.size === 0) return;
    this.#suspending = true;
    const waits = [...this.#waiting];
    for (const wait of waits) clearTimeout(wait.timer);
    const times = waits.map((w) => w.wakeAt).filter((t): t is Date => t !== null);
    const wakeAt = times.length > 0 ? new Date(Math.min(...times.map((t) => t.getTime()))) : null;
    const status = waits.every((w) => w.kind === "sleep") ? "sleeping" : "waiting";
    const reason = [...new Set(waits.map((w) => w.kind))].join(",");
    let failure: Error;
    try {
      await this.#suspend({ status, wakeAt, reason });
      failure = new Error("suspended");
    } catch (error) {
      failure = error instanceof Error ? error : new Error(String(error));
    }
    this.#waiting.clear();
    for (const wait of waits) wait.reject(failure);
  }

  /** The workflow has returned or thrown: stop timers and never suspend after this. */
  close(): void {
    this.#closed = true;
    for (const wait of this.#waiting) clearTimeout(wait.timer);
  }

  /** Called when the workflow returns: saved steps it never reached mean the code took another path. */
  assertFullyReplayed(): void {
    if (this.#problem) return;
    for (const [seq, saved] of this.#saved) {
      if (seq >= this.#nextSeq) {
        this.#nonDeterminism(seq, saved, { name: "", kind: "end" });
      }
    }
  }

  async #recordAttempt(seq: number, failure: SerializedError): Promise<void> {
    const attempt = await this.#engine(() => recordAttempt(this.#db, { ...this.#lease(), seq, error: failure }));
    if (attempt === null) this.#leaseLost("attempt rejected");
  }

  async #saveFailure(seq: number, name: string, kind: StepKind, failure: SerializedError): Promise<never> {
    const written = await this.#engine(() =>
      checkpoint(this.#db, { ...this.#lease(), seq, name, kind, status: "failed", error: failure }),
    );
    if (!written) this.#leaseLost("checkpoint rejected");
    throw new StepError(name, seq, failure);
  }

  /** Releases the lease until the wake time and unwinds the workflow. A later claim replays the run. */
  async #suspend(timing: Pick<SuspendParams, "status" | "reason"> & ({ delayMs: number } | { wakeAt: Date | null })): Promise<never> {
    const suspended = await this.#engine(() => suspendRun(this.#db, { ...this.#lease(), ...timing }));
    if (!suspended) this.#leaseLost("suspend rejected");
    const error = new RunSuspendedError(this.runId, timing.reason);
    this.#setProblem({ kind: "suspended", error });
    throw error;
  }

  #replayed(seq: number, name: string, kind: StepKind): StepRecord | undefined {
    this.#throwIfProblem();
    const saved = this.#saved.get(seq);
    if (saved && (saved.name !== name || saved.kind !== kind)) this.#nonDeterminism(seq, saved, { name, kind });
    return saved;
  }

  #lease() {
    return { runId: this.runId, fencingToken: this.#fencingToken, workerId: this.#workerId };
  }

  async #engine<R>(operation: () => Promise<R>): Promise<R> {
    try {
      return await operation();
    } catch (error) {
      if (error instanceof SerializationError) throw error;
      const failure = new EngineUnavailableError(error);
      this.#setProblem({ kind: "engine", error: failure });
      throw failure;
    }
  }

  #throwIfProblem(): void {
    if (this.#problem) throw this.#problem.error;
  }

  #throwIfStopped(): void {
    this.#throwIfProblem();
    if (this.signal.aborted) {
      const reason: unknown = this.signal.reason;
      throw reason instanceof Error ? reason : new LeaseLostError(this.runId, "aborted");
    }
  }

  #leaseLost(how: string): never {
    const error = new LeaseLostError(this.runId, how);
    this.#setProblem({ kind: "lease_lost", error });
    throw error;
  }

  #nonDeterminism(seq: number, saved: StepRecord, actual: NonDeterminismError["actual"]): never {
    const error = new NonDeterminismError(this.runId, seq, { name: saved.name, kind: saved.kind }, actual);
    this.#setProblem({ kind: "non_determinism", error });
    throw error;
  }

  #setProblem(problem: ContextProblem): void {
    if (this.#problem) return;
    this.#problem = problem;
    this.#internal.abort(problem.error);
  }
}

/**
 * Settles with `work`, or rejects with the signal's reason as soon as it aborts. Step code that ignores
 * the signal keeps running in the background, but this execution stops waiting for it.
 */
function untilAborted<T>(work: Promise<T>, signal: AbortSignal): Promise<T> {
  if (signal.aborted) return Promise.reject(signal.reason as Error);
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(signal.reason as Error);
    signal.addEventListener("abort", onAbort, { once: true });
    work.finally(() => signal.removeEventListener("abort", onAbort)).then(resolve, reject);
  });
}

/** Waits `ms`, or rejects with the signal's reason if it aborts first. */
function sleep(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.reject(signal.reason as Error);
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal.reason as Error);
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal.addEventListener("abort", onAbort, { once: true });
  });
}

function requireStepName(name: string): void {
  if (typeof name !== "string" || name.trim() === "") throw new TypeError("A step needs a non-empty name");
}
