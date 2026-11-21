import { randomUUID } from "node:crypto";
import {
  canConnect,
  checkpoint,
  checkChild,
  completeWait,
  consumeSignal,
  decode,
  failWait,
  isCancelRequested,
  parseDuration,
  recordAttempt,
  runTransactionalStep,
  SerializationError,
  serializeError,
  startChild,
  startWait,
  suspendRun,
  suspendWaiting,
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
  CancelledError,
  ChildFailedError,
  CompensationError,
  EngineUnavailableError,
  LeaseLostError,
  NonDeterminismError,
  NonRetryableError,
  RunSuspendedError,
  StepError,
} from "./errors.ts";
import { backoffDelay, resolveRetryPolicy, type RetryOptions } from "./retry.ts";
import type { RunSpan } from "./tracing.ts";
import type { Workflow } from "./workflow.ts";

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
  /**
   * Waits for a signal sent with tenaz.signal(runId, name, payload) and returns its payload (design 3.7).
   * Signals that arrived earlier are taken oldest first, each by one wait. Returns null when the timeout or
   * the deadline passes first. The run gives up its lease while it waits.
   */
  waitForEvent<T = unknown>(name: string, options?: WaitForEventOptions): Promise<T | null>;
  /**
   * Starts a child run and waits for its result (design 3.7). The child gets the idempotency key
   * `<runId>:<seq>`, so a replay never starts it twice. Throws ChildFailedError if the child fails.
   */
  child<I, O>(name: string, workflow: Workflow<I, O>, input: I, options?: ChildOptions): Promise<O>;
  /** Starts another run without waiting for it, exactly once, and returns its id. */
  start<I, O>(name: string, workflow: Workflow<I, O>, input: I, options?: ChildOptions): Promise<string>;
  /**
   * Runs `body` as a saga (design 3.8): after each step, register its undo with saga.add. If the body fails
   * or the run is cancelled, the undos run in reverse order, each as a durable step, and the error is thrown
   * again. If an undo fails, the others still run and a CompensationError is thrown.
   */
  saga<T>(body: (saga: Saga) => T | Promise<T>): Promise<Awaited<T>>;
  /** The current time, saved on first execution so a replay gets the same Date. */
  now(): Promise<Date>;
  /** A random number in [0, 1), saved so a replay gets the same one. */
  random(): Promise<number>;
  /** A random UUID, saved so a replay gets the same one. */
  uuid(): Promise<string>;
  /**
   * A version marker (design 3.10): `if (await ctx.patched("add-tax")) { new code } else { old code }`.
   * A run that reaches this point live saves the marker and takes the new path; a run that already went past
   * it with older code has something else saved here, gets false and keeps to the old path.
   */
  patched(id: string): Promise<boolean>;
  /** Once no run on the old path is left: accepts a saved marker for `id` and otherwise does nothing. */
  deprecatePatch(id: string): Promise<void>;
}

export interface Saga {
  /** Registers the undo for work just done. It runs as a step called `name` if the saga compensates. */
  add(name: string, undo: (info: StepInfo) => unknown, options?: StepOptions): void;
}

export interface ChildOptions {
  /** Defaults to the parent's queue. */
  readonly queue?: string;
  readonly priority?: number;
}

export interface WaitForEventOptions {
  /** Give up after this long, e.g. "3d". */
  readonly timeout?: Duration;
  /** Give up at this time. */
  readonly until?: Date;
}

interface BlockedWait {
  readonly seq: number;
  readonly kind: WaitKind;
  readonly wakeAt: Date | null;
  /** For signal waits: the signal name. */
  readonly signal?: string;
  /** For child waits: the child's idempotency key and the step name. */
  readonly childKey?: string;
  readonly stepName?: string;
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
  /** The run was already asked to cancel when it was claimed. */
  readonly cancelRequested?: boolean;
  /** Aborted by the worker when a heartbeat shows the run was asked to cancel. */
  readonly cancelSignal?: AbortSignal | undefined;
  /** The tracing span of this execution: each step attempt gets a span under it. */
  readonly span?: RunSpan | undefined;
}

/** The step saved where a cancellation was delivered, so a replay delivers it at the same point. */
export const CANCEL_MARKER = "$cancel";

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
  #cancelRequested = false;
  readonly #span: RunSpan | undefined;
  #cancelDelivered = false;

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
    this.#cancelRequested = options.cancelRequested ?? false;
    this.#span = options.span;
    options.cancelSignal?.addEventListener("abort", () => void this.#onCancelRequested(), { once: true });
  }

  /** True once a CancelledError was thrown into the workflow: the run ends cancelled whatever it returns. */
  get cancelDelivered(): boolean {
    return this.#cancelDelivered;
  }

  /** Set once something makes the rest of this execution meaningless. */
  get problem(): ContextProblem | undefined {
    return this.#problem;
  }

  async step<T>(name: string, fn: (info: StepInfo) => T | Promise<T>, options?: StepOptions): Promise<Awaited<T>> {
    requireStepName(name);
    return this.#runStep(name, fn, options);
  }

  async now(): Promise<Date> {
    return this.#runStep("$now", () => new Date());
  }

  async random(): Promise<number> {
    return this.#runStep("$random", () => Math.random());
  }

  async uuid(): Promise<string> {
    return this.#runStep("$uuid", () => randomUUID());
  }

  async patched(id: string): Promise<boolean> {
    requireStepName(id);
    this.#throwIfProblem();
    const seq = this.#nextSeq;
    const saved = this.#saved.get(seq);
    if (saved) {
      if (saved.kind !== "patch" || saved.name !== id) return false; // an older run: leave its history alone
      this.#nextSeq++;
      return true;
    }
    this.#nextSeq++;
    await this.#tracked(async () => {
      const written = await this.#engine(() =>
        checkpoint(this.#db, { ...this.#lease(), seq, name: id, kind: "patch", status: "completed", output: true }),
      );
      if (!written) this.#leaseLost("patch marker rejected");
    });
    return true;
  }

  // Kept async so it can be awaited like every other ctx call, and change later without breaking callers.
  // eslint-disable-next-line @typescript-eslint/require-await
  async deprecatePatch(id: string): Promise<void> {
    requireStepName(id);
    this.#throwIfProblem();
    const saved = this.#saved.get(this.#nextSeq);
    if (saved?.kind === "patch" && saved.name === id) this.#nextSeq++;
  }

  /** ctx.step without the name check, for the values Tenaz saves under its own "$" names. */
  async #runStep<T>(name: string, fn: (info: StepInfo) => T | Promise<T>, options?: StepOptions): Promise<Awaited<T>> {
    const seq = this.#nextSeq++;
    const saved = this.#replayed(seq, name, "step");
    if (saved?.status === "completed") return decode(saved.encodedOutput) as Awaited<T>;
    if (saved?.status === "failed") {
      throw new StepError(name, seq, saved.error ?? { name: "Error", message: "The step failed" });
    }
    await this.#boundary(seq, undefined);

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
    await this.#boundary(seq, undefined);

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
    if (previous) {
      // A take-over interrupted the backoff wait: wait out at least its shortest possible length (I10),
      // counted from when the last attempt failed.
      const resumeAt = previous.lastFailedAt.getTime() + backoffDelay(policy, previous.attempts, () => 0);
      const remaining = resumeAt - (Date.now() + this.#clockOffsetMs);
      if (remaining > this.#longRetryDelayMs) {
        const suspended = await this.#suspend({ status: "sleeping", wakeAt: new Date(resumeAt), reason: "retry" });
        if (suspended === "cancel_requested") await this.#boundary(seq, undefined);
      } else if (remaining > 0) {
        await sleep(remaining, this.signal);
      }
    }

    for (let attempt = (previous?.attempts ?? 0) + 1; ; attempt++) {
      this.#throwIfStopped();
      const stepSpan = this.#span?.startStep({ name, seq, kind, attempt });
      let result: Awaited<ReturnType<typeof attemptOnce>>;
      try {
        result = await attemptOnce(attempt);
      } catch (error) {
        stepSpan?.end(serializeError(error));
        throw error;
      }
      stepSpan?.end(result.ok ? null : serializeError(result.error));
      if (result.ok) return decode(result.encodedOutput) as T;

      this.#throwIfStopped();
      const failure = serializeError(result.error);
      await this.#recordAttempt(seq, failure);
      const permanent = result.error instanceof NonRetryableError || result.error instanceof SerializationError;
      if (permanent || attempt >= policy.maxAttempts) return this.#saveFailure(seq, name, kind, failure);
      const delay = backoffDelay(policy, attempt);
      if (delay > this.#longRetryDelayMs) {
        const suspended = await this.#suspend({ status: "sleeping", delayMs: delay, reason: "retry" });
        if (suspended === "cancel_requested") await this.#boundary(seq, undefined);
      }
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
    if (saved?.status === "failed") this.#replayCancelled();
    this.#throwIfStopped();
    await this.#boundary(seq, saved);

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

  /** Parks a branch on a wait. It resolves in place (a timer, a signal), or rejects when the run suspends. */
  #block(spec: Omit<BlockedWait, "resolve" | "reject" | "timer">): Promise<unknown> {
    this.#throwIfStopped();
    const { promise, resolve, reject } = Promise.withResolvers<unknown>();
    promise.catch(() => {}); // a branch the workflow abandoned must not raise an unhandled rejection
    const wait: BlockedWait = { ...spec, resolve, reject };
    this.#waiting.add(wait);
    this.#armTimer(wait);
    if (this.#active === 0) this.#scheduleCheck();
    return promise;
  }

  /** While other branches keep the run busy, a wait with a wake time finishes in place when the time comes. */
  #armTimer(wait: BlockedWait): void {
    if (!wait.wakeAt) return;
    const delay = Math.max(0, wait.wakeAt.getTime() - (Date.now() + this.#clockOffsetMs)) + 5;
    wait.timer = setTimeout(() => void this.#tryFinish(wait, true), delay);
  }

  /** Tries to finish a blocked wait now: a sleep whose time has come, a signal that arrived, a timeout. */
  async #tryFinish(wait: BlockedWait, rearm: boolean): Promise<void> {
    if (this.#problem || this.#closed || this.#suspending || !this.#waiting.has(wait)) return;
    let outcome: { done: true; value: unknown } | { done: false };
    try {
      outcome = await this.#tracked(() => this.#finishWait(wait));
    } catch (error) {
      this.#waiting.delete(wait);
      wait.reject(error instanceof Error ? error : new Error(String(error)));
      return;
    }
    if (outcome.done) {
      this.#waiting.delete(wait);
      wait.resolve(outcome.value);
    } else if (rearm) {
      this.#armTimer(wait);
    }
  }

  async #finishWait(wait: BlockedWait): Promise<{ done: true; value: unknown } | { done: false }> {
    if (wait.kind === "sleep") return (await this.#completeSleep(wait.seq)) ? { done: true, value: undefined } : { done: false };
    if (wait.kind === "wait" && wait.signal !== undefined) return this.#consume(wait.seq, wait.signal);
    if (wait.kind === "child" && wait.childKey !== undefined) return this.#checkChild(wait.seq, wait.childKey, wait.stepName ?? "");
    return { done: false };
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
    if (this.#cancelRequested && !this.#cancelDelivered) {
      await this.#cancelBlockedWaits();
      return;
    }
    this.#suspending = true;
    const waits = [...this.#waiting];
    for (const wait of waits) clearTimeout(wait.timer);
    const times = waits.map((w) => w.wakeAt).filter((t): t is Date => t !== null);
    const wakeAt = times.length > 0 ? new Date(Math.min(...times.map((t) => t.getTime()))) : null;
    const status = waits.every((w) => w.kind === "sleep") ? "sleeping" : "waiting";
    const reason = [...new Set(waits.map((w) => w.kind))].join(",");
    const signalNames = [...new Set(waits.flatMap((w) => (w.signal === undefined ? [] : [w.signal])))];
    const childKeys = waits.flatMap((w) => (w.childKey === undefined ? [] : [w.childKey]));

    let failure: Error;
    try {
      if (signalNames.length === 0 && childKeys.length === 0) {
        if ((await this.#suspend({ status, wakeAt, reason })) === "cancel_requested") {
          this.#suspending = false;
          this.#cancelRequested = true;
          await this.#cancelBlockedWaits();
          return;
        }
      } else {
        const db = this.#db;
        if (!canConnect(db)) throw new TypeError("Waiting for signals or children needs a pg pool that can hand out a connection");
        const outcome = await this.#engine(() =>
          suspendWaiting(db, { ...this.#lease(), status, wakeAt, signalNames, childKeys, reason }),
        );
        if (outcome === "lease_lost") this.#leaseLost("suspend rejected");
        if (outcome === "cancel_requested") {
          this.#suspending = false;
          this.#cancelRequested = true;
          await this.#cancelBlockedWaits();
          return;
        }
        if (outcome === "retry") {
          // A signal arrived or a child finished before the run could suspend: deliver it and look again.
          this.#suspending = false;
          for (const wait of waits) this.#armTimer(wait);
          await Promise.all(waits.filter((w) => w.signal !== undefined || w.childKey !== undefined).map((w) => this.#tryFinish(w, false)));
          if (this.#active === 0 && this.#waiting.size > 0) this.#scheduleCheck();
          return;
        }
        const error = new RunSuspendedError(this.runId, reason);
        this.#setProblem({ kind: "suspended", error });
        throw error;
      }
      failure = new Error("suspended");
    } catch (error) {
      failure = error instanceof Error ? error : new Error(String(error));
    }
    this.#waiting.clear();
    for (const wait of waits) wait.reject(failure);
  }

  async waitForEvent<T = unknown>(name: string, options: WaitForEventOptions = {}): Promise<T | null> {
    if (options.until !== undefined && options.timeout !== undefined) throw new TypeError("Give until or timeout, not both");
    if (options.until !== undefined && (!(options.until instanceof Date) || Number.isNaN(options.until.getTime()))) {
      throw new TypeError("until must be a valid Date");
    }
    const timing =
      options.until !== undefined
        ? { wakeAt: options.until }
        : options.timeout !== undefined
          ? { delayMs: parseDuration(options.timeout) }
          : { wakeAt: null };

    requireStepName(name);
    const seq = this.#nextSeq++;
    const saved = this.#replayed(seq, name, "wait");
    if (saved?.status === "completed") return decode(saved.encodedOutput) as T | null;
    if (saved?.status === "failed") this.#replayCancelled();
    if (!canConnect(this.#db)) throw new TypeError("ctx.waitForEvent needs a pg pool that can hand out a connection");
    this.#throwIfStopped();
    await this.#boundary(seq, saved);

    const pending = await this.#tracked(async () => {
      let wakeAt = saved?.wakeAt ?? null;
      if (!saved) {
        const started = await this.#engine(() => startWait(this.#db, { ...this.#lease(), seq, name, kind: "wait", ...timing }));
        if (!started) this.#leaseLost("wait rejected");
        this.#clockOffsetMs = started.dbNow.getTime() - Date.now();
        wakeAt = started.wakeAt;
      }
      const outcome = await this.#consume(seq, name);
      return outcome.done ? outcome : { done: false as const, wakeAt };
    });
    if (pending.done) return pending.value as T | null;
    return (await this.#block({ seq, kind: "wait", wakeAt: pending.wakeAt, signal: name })) as T | null;
  }

  async child<I, O>(name: string, workflow: Workflow<I, O>, input: I, options: ChildOptions = {}): Promise<O> {
    requireStepName(name);
    const seq = this.#nextSeq++;
    const saved = this.#replayed(seq, name, "child");
    if (saved?.status === "completed") return decode(saved.encodedOutput) as O;
    if (saved?.status === "failed") {
      if (saved.error?.name === "CancelledError") this.#replayCancelled();
      throw new ChildFailedError(name, seq, saved.error ?? { name: "Error", message: "The child failed" });
    }
    const db = this.#db;
    if (!canConnect(db)) throw new TypeError("ctx.child needs a pg pool that can hand out a connection");
    this.#throwIfStopped();
    await this.#boundary(seq, saved);

    const childKey = `${this.runId}:${seq}`;
    const outcome = await this.#tracked(async () => {
      if (!saved) {
        const started = await this.#engine(() =>
          startChild(db, {
            ...this.#lease(),
            seq,
            name,
            idempotencyKey: childKey,
            workflowName: workflow.name,
            workflowVersion: workflow.version,
            input,
            queue: options.queue ?? null,
            priority: options.priority ?? 0,
            mode: "wait",
          }),
        );
        if (started.status === "lease_lost") this.#leaseLost("child start rejected");
      }
      return this.#checkChild(seq, childKey, name);
    });
    if (outcome.done) return outcome.value as O;
    return (await this.#block({ seq, kind: "child", wakeAt: null, childKey, stepName: name })) as O;
  }

  async start<I, O>(name: string, workflow: Workflow<I, O>, input: I, options: ChildOptions = {}): Promise<string> {
    requireStepName(name);
    const seq = this.#nextSeq++;
    const saved = this.#replayed(seq, name, "step");
    if (saved?.status === "completed") return decode(saved.encodedOutput) as string;
    const db = this.#db;
    if (!canConnect(db)) throw new TypeError("ctx.start needs a pg pool that can hand out a connection");
    this.#throwIfStopped();
    await this.#boundary(seq, undefined);
    return this.#tracked(async () => {
      const started = await this.#engine(() =>
        startChild(db, {
          ...this.#lease(),
          seq,
          name,
          idempotencyKey: `${this.runId}:${seq}`,
          workflowName: workflow.name,
          workflowVersion: workflow.version,
          input,
          queue: options.queue ?? null,
          priority: options.priority ?? 0,
          mode: "detach",
        }),
      );
      if (started.status === "lease_lost") this.#leaseLost("run start rejected");
      return started.childRunId;
    });
  }

  async saga<T>(body: (saga: Saga) => T | Promise<T>): Promise<Awaited<T>> {
    const undos: { name: string; undo: (info: StepInfo) => unknown; options: StepOptions | undefined }[] = [];
    const saga: Saga = {
      add: (name, undo, options) => {
        requireStepName(name);
        undos.push({ name, undo, options });
      },
    };
    try {
      return await body(saga);
    } catch (error) {
      // A lost lease or a suspension is not the workflow failing: the run carries on elsewhere or later.
      if (this.#problem || this.signal.aborted) throw error;
      const failures: SerializedError[] = [];
      for (const { name, undo, options } of undos.reverse()) {
        try {
          await this.step(name, undo, options);
        } catch (undoError) {
          if (this.#problem || this.signal.aborted) throw undoError;
          failures.push(undoError instanceof StepError ? undoError.failure : serializeError(undoError));
        }
      }
      if (failures.length > 0) throw new CompensationError(serializeError(error), failures);
      throw error;
    }
  }

  /** Under the parent's lock: the child's result if it has finished. Throws ChildFailedError if it failed. */
  async #checkChild(seq: number, childKey: string, name: string): Promise<{ done: true; value: unknown } | { done: false }> {
    const db = this.#db;
    if (!canConnect(db)) throw new TypeError("ctx.child needs a pg pool that can hand out a connection");
    const result = await this.#engine(() => checkChild(db, { ...this.#lease(), seq, idempotencyKey: childKey }));
    if (result.status === "lease_lost") this.#leaseLost("child check rejected");
    if (result.status === "succeeded") return { done: true, value: decode(result.encodedOutput) };
    if (result.status === "failed") throw new ChildFailedError(name, seq, result.error);
    return { done: false };
  }

  /** Takes the oldest unconsumed signal for a wait step, or its timeout. */
  async #consume(seq: number, signal: string): Promise<{ done: true; value: unknown } | { done: false }> {
    const db = this.#db;
    if (!canConnect(db)) throw new TypeError("Waiting for signals needs a pg pool that can hand out a connection");
    const result = await this.#engine(() => consumeSignal(db, { ...this.#lease(), seq, signal }));
    if (result.status === "lease_lost") this.#leaseLost("signal wait rejected");
    if (result.status === "consumed") return { done: true, value: decode(result.encodedPayload) };
    if (result.status === "timed_out") return { done: true, value: null };
    this.#clockOffsetMs = result.dbNow.getTime() - Date.now();
    return { done: false };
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
  /**
   * Releases the lease until the wake time and unwinds the workflow; a later claim replays the run.
   * Returns "cancel_requested" instead when the run was asked to cancel: the caller delivers that.
   */
  async #suspend(timing: Pick<SuspendParams, "status" | "reason"> & ({ delayMs: number } | { wakeAt: Date | null })): Promise<"cancel_requested"> {
    const suspended = await this.#engine(() => suspendRun(this.#db, { ...this.#lease(), ...timing }));
    if (!suspended) {
      const cancel = await this.#engine(() => isCancelRequested(this.#db, this.#lease()));
      if (cancel) return "cancel_requested";
      this.#leaseLost("suspend rejected");
    }
    const error = new RunSuspendedError(this.runId, timing.reason);
    this.#setProblem({ kind: "suspended", error });
    throw error;
  }

  /** A new step boundary: a pending cancellation is delivered here, saved so a replay delivers it here too. */
  async #boundary(seq: number, pendingWait: StepRecord | undefined): Promise<void> {
    if (!this.#cancelRequested || this.#cancelDelivered) return;
    this.#cancelDelivered = true;
    const error = new CancelledError();
    const failure = serializeError(error);
    const saved = await this.#tracked(() =>
      this.#engine(async () =>
        pendingWait
          ? failWait(this.#db, { ...this.#lease(), seq, error: failure })
          : (await checkpoint(this.#db, { ...this.#lease(), seq, name: CANCEL_MARKER, kind: "step", status: "failed", error: failure })) !== null,
      ),
    );
    if (!saved) this.#leaseLost("cancellation rejected");
    throw error;
  }

  /** Replay reached the point where the cancellation was delivered before. */
  #replayCancelled(): never {
    this.#cancelDelivered = true;
    throw new CancelledError();
  }

  async #onCancelRequested(): Promise<void> {
    if (this.#cancelRequested) return;
    this.#cancelRequested = true;
    if (!this.#suspending) await this.#cancelBlockedWaits();
  }

  /** Delivers the cancellation to every blocked wait: each wait step is saved as cancelled. */
  async #cancelBlockedWaits(): Promise<void> {
    if (this.#cancelDelivered || this.#waiting.size === 0 || this.#problem || this.#closed) return;
    this.#cancelDelivered = true;
    const waits = [...this.#waiting];
    this.#waiting.clear();
    const error = new CancelledError();
    const failure = serializeError(error);
    await this.#tracked(async () => {
      for (const wait of waits) {
        clearTimeout(wait.timer);
        try {
          const saved = await this.#engine(() => failWait(this.#db, { ...this.#lease(), seq: wait.seq, error: failure }));
          if (!saved) this.#leaseLost("cancellation rejected");
          wait.reject(error);
        } catch (failed) {
          wait.reject(failed instanceof Error ? failed : new Error(String(failed)));
        }
      }
    });
  }


  #replayed(seq: number, name: string, kind: StepKind): StepRecord | undefined {
    this.#throwIfProblem();
    const saved = this.#saved.get(seq);
    if (saved?.name === CANCEL_MARKER) this.#replayCancelled();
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
  if (name.startsWith("$")) throw new TypeError(`Step names starting with "$" are kept for Tenaz: ${name}`);
}
