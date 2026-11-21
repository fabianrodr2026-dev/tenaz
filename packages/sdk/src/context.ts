import {
  checkpoint,
  decode,
  recordAttempt,
  SerializationError,
  serializeError,
  type Queryable,
  type SerializedError,
  type StepKind,
  type StepRecord,
} from "@tenaz/core";
import { EngineUnavailableError, LeaseLostError, NonDeterminismError, StepError } from "./errors.ts";

export interface StepInfo {
  /** `<runId>:<seq>`. The same on every attempt and replay; send it to services that deduplicate. */
  readonly idempotencyKey: string;
  /** 1 for the first attempt. */
  readonly attempt: number;
  /** Aborted when this worker loses the run's lease or shuts down. */
  readonly signal: AbortSignal;
}

/** What a workflow function receives. Every call takes the next sequence number, in call order. */
export interface WorkflowContext {
  readonly runId: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  /**
   * Runs `fn` once and saves its result. On replay the saved result is returned and `fn` is skipped.
   * At-least-once: if the worker dies after `fn` and before the save, `fn` runs again with the same key.
   */
  step<T>(name: string, fn: (info: StepInfo) => T | Promise<T>): Promise<Awaited<T>>;
}

export type ContextProblem =
  | { readonly kind: "lease_lost"; readonly error: LeaseLostError }
  | { readonly kind: "engine"; readonly error: EngineUnavailableError }
  | { readonly kind: "non_determinism"; readonly error: NonDeterminismError };

export interface RunContextOptions {
  readonly db: Queryable;
  readonly runId: string;
  readonly fencingToken: bigint;
  readonly workerId: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  readonly steps: readonly StepRecord[];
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
    this.signal = options.signal ? AbortSignal.any([options.signal, this.#internal.signal]) : this.#internal.signal;
  }

  /** Set once something makes the rest of this execution meaningless. */
  get problem(): ContextProblem | undefined {
    return this.#problem;
  }

  async step<T>(name: string, fn: (info: StepInfo) => T | Promise<T>): Promise<Awaited<T>> {
    requireStepName(name);
    const seq = this.#nextSeq++;
    const saved = this.#replayed(seq, name, "step");
    if (saved?.status === "completed") return decode(saved.encodedOutput) as Awaited<T>;
    if (saved?.status === "failed") {
      throw new StepError(name, seq, saved.error ?? { name: "Error", message: "The step failed" });
    }

    this.#throwIfStopped();
    let output: Awaited<T>;
    try {
      output = await untilAborted(
        Promise.resolve().then(() => fn({ idempotencyKey: `${this.runId}:${seq}`, attempt: 1, signal: this.signal })),
        this.signal,
      );
    } catch (error) {
      this.#throwIfStopped();
      return this.#failStep(seq, name, serializeError(error));
    }
    this.#throwIfStopped();

    let written;
    try {
      written = await this.#engine(() =>
        checkpoint(this.#db, { ...this.#lease(), seq, name, kind: "step", status: "completed", output }),
      );
    } catch (error) {
      if (error instanceof SerializationError) return this.#failStep(seq, name, serializeError(error));
      throw error;
    }
    if (!written) this.#leaseLost("checkpoint rejected");
    return decode(written.encodedOutput) as Awaited<T>;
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

  async #failStep(seq: number, name: string, failure: SerializedError): Promise<never> {
    const attempt = await this.#engine(() => recordAttempt(this.#db, { ...this.#lease(), seq, error: failure }));
    if (attempt === null) this.#leaseLost("attempt rejected");
    const written = await this.#engine(() =>
      checkpoint(this.#db, { ...this.#lease(), seq, name, kind: "step", status: "failed", error: failure }),
    );
    if (!written) this.#leaseLost("checkpoint rejected");
    throw new StepError(name, seq, failure);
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

function requireStepName(name: string): void {
  if (typeof name !== "string" || name.trim() === "") throw new TypeError("A step needs a non-empty name");
}
