import { TenazError, type SerializedError, type StepKind } from "@tenaz/core";

export { SerializationError, TenazError, type SerializedError } from "@tenaz/core";

/** This worker no longer holds the run's lease. It must stop and write nothing more for the run. */
export class LeaseLostError extends TenazError {
  override name = "LeaseLostError";
  readonly runId: string;

  constructor(runId: string, how: string) {
    super(`Run ${runId} is no longer leased to this worker (${how})`);
    this.runId = runId;
  }
}

/** The worker is shutting down. Runs it was executing are given back for another worker. */
export class WorkerStoppingError extends TenazError {
  override name = "WorkerStoppingError";

  constructor() {
    super("The worker is shutting down");
  }
}

/** Replay reached a different step than the one saved at that position. The run fails and is not retried. */
export class NonDeterminismError extends TenazError {
  override name = "NonDeterminismError";
  readonly code = "non_determinism";
  readonly seq: number;
  readonly expected: { readonly name: string; readonly kind: StepKind };
  readonly actual: { readonly name: string; readonly kind: StepKind | "end" };

  constructor(
    runId: string,
    seq: number,
    expected: { name: string; kind: StepKind },
    actual: { name: string; kind: StepKind | "end" },
  ) {
    const called = actual.kind === "end" ? "the workflow returned" : `the code called "${actual.name}" (${actual.kind})`;
    super(`Run ${runId} replayed differently at step ${seq}: expected step "${expected.name}" (${expected.kind}), ${called}`);
    this.seq = seq;
    this.expected = expected;
    this.actual = actual;
  }
}

/**
 * A step threw. The workflow can catch this and carry on. On replay the same StepError is thrown again
 * from the saved failure, so code that catches it takes the same path every time.
 */
export class StepError extends TenazError {
  override name = "StepError";
  readonly stepName: string;
  readonly seq: number;
  /** The original error as stored: name, message, code and stack. */
  readonly failure: SerializedError;
  readonly code: string | undefined;

  constructor(stepName: string, seq: number, failure: SerializedError) {
    super(`Step "${stepName}" failed: ${failure.message}`);
    this.stepName = stepName;
    this.seq = seq;
    this.failure = failure;
    this.code = failure.code;
  }
}

/** Throw this from a step to fail it at once, without the retries it would otherwise get (e.g. on an HTTP 422). */
export class NonRetryableError extends TenazError {
  override name = "NonRetryableError";
  readonly code: string | undefined;

  constructor(message: string, options: { readonly code?: string; readonly cause?: unknown } = {}) {
    super(message, "cause" in options ? { cause: options.cause } : undefined);
    this.code = options.code;
  }
}

/**
 * The run gave up its lease to wait (a long retry delay, a sleep, a signal or a child).
 * Thrown through the workflow to unwind it; this execution ends and a later claim replays the run.
 */
export class RunSuspendedError extends TenazError {
  override name = "RunSuspendedError";

  constructor(runId: string, reason: string) {
    super(`Run ${runId} is waiting (${reason}) and has given up its lease`);
  }
}

/**
 * The run was asked to cancel (tenaz.cancel). Thrown into the workflow at its next step boundary, or into the
 * waits it is blocked on. The workflow may catch it to clean up with more steps; the run still ends cancelled.
 */
export class CancelledError extends TenazError {
  override name = "CancelledError";
  readonly code = "cancelled";

  constructor(message = "The run was cancelled") {
    super(message);
  }
}

/** A saga's undo failed while compensating. The other undos still ran; `original` is what started it. */
export class CompensationError extends TenazError {
  override name = "CompensationError";
  readonly original: SerializedError;
  readonly failures: readonly SerializedError[];

  constructor(original: SerializedError, failures: readonly SerializedError[]) {
    const list = failures.map((f) => f.message).join("; ");
    super(`${original.message}; then ${failures.length} ${failures.length === 1 ? "undo" : "undos"} failed: ${list}`);
    this.original = original;
    this.failures = failures;
  }
}

/** A run that was waited on ended as failed or cancelled. */
export class RunFailedError extends TenazError {
  override name = "RunFailedError";
  readonly runId: string;
  readonly status: "failed" | "cancelled";
  /** The error stored on the run. */
  readonly error: SerializedError;

  constructor(runId: string, status: "failed" | "cancelled", error: SerializedError) {
    super(`Run ${runId} ${status}: ${error.message}`);
    this.runId = runId;
    this.status = status;
    this.error = error;
  }
}

export class RunNotFoundError extends TenazError {
  override name = "RunNotFoundError";
  readonly runId: string;

  constructor(runId: string) {
    super(`Run ${runId} does not exist`);
    this.runId = runId;
  }
}

/** Waiting for a run's result took longer than allowed. The run itself carries on. */
export class WaitTimeoutError extends TenazError {
  override name = "WaitTimeoutError";
  readonly runId: string;

  constructor(runId: string, timeoutMs: number) {
    super(`Run ${runId} did not finish within ${timeoutMs} ms`);
    this.runId = runId;
  }
}

/**
 * A child run started with ctx.child failed or was cancelled. Thrown in the parent, which can catch it.
 * `failure` is the child's own error; replay throws the same one again.
 */
export class ChildFailedError extends TenazError {
  override name = "ChildFailedError";
  readonly stepName: string;
  readonly seq: number;
  readonly failure: SerializedError;
  readonly code: string | undefined;

  constructor(stepName: string, seq: number, failure: SerializedError) {
    super(`Child "${stepName}" failed: ${failure.message}`);
    this.stepName = stepName;
    this.seq = seq;
    this.failure = failure;
    this.code = failure.code;
  }
}

/** Tenaz's own database calls failed. The run is left for the reaper to recover; it is not failed. */
export class EngineUnavailableError extends TenazError {
  override name = "EngineUnavailableError";

  constructor(cause: unknown) {
    super(`The Tenaz database could not be reached: ${cause instanceof Error ? cause.message : String(cause)}`, { cause });
  }
}
