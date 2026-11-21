import {
  canConnect,
  checkpoint,
  decode,
  recordAttempt,
  runTransactionalStep,
  SerializationError,
  serializeError,
  suspendRun,
  type AttemptRecord,
  type Queryable,
  type SerializedError,
  type StepKind,
  type StepRecord,
  type SuspendParams,
  type TxClient,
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
