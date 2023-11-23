import { decode, encodeText } from "./codec.ts";
import type { Queryable } from "./db.ts";
import type { SerializedError } from "./errors.ts";
import { sql } from "./sql.ts";

export type StepKind = "step" | "tx" | "sleep" | "wait" | "child" | "patch";
export type StepStatus = "pending" | "completed" | "failed";

export interface StepRecord {
  readonly seq: number;
  readonly name: string;
  readonly kind: StepKind;
  readonly status: StepStatus;
  /** The output as stored. Decode it with the codec. */
  readonly encodedOutput: unknown;
  readonly error: SerializedError | null;
  readonly wakeAt: Date | null;
}

interface Guard {
  readonly runId: string;
  readonly fencingToken: bigint;
  readonly workerId?: string | null;
}

export type CheckpointParams = Guard & {
  readonly seq: number;
  readonly name: string;
  readonly kind: StepKind;
} & (
    | { readonly status: "completed"; readonly output: unknown }
    | { readonly status: "failed"; readonly error: SerializedError }
  );

export interface WrittenCheckpoint {
  /** The output exactly as the database returned it, so a first run and a replay see the same value. */
  readonly encodedOutput: unknown;
}

export async function loadSteps(db: Queryable, runId: string): Promise<StepRecord[]> {
  const { rows } = await db.query<{
    seq: number;
    name: string;
    kind: StepKind;
    status: StepStatus;
    output: unknown;
    error: unknown;
    wake_at: Date | null;
  }>(sql("load_steps"), [runId]);
  return rows.map((row) => ({
    seq: row.seq,
    name: row.name,
    kind: row.kind,
    status: row.status,
    encodedOutput: row.output,
    error: row.error === null ? null : (decode(row.error) as SerializedError),
    wakeAt: row.wake_at,
  }));
}

/**
 * Saves a step's result once, only while the caller still holds the run's lease.
 * Returns null when the lease is gone or the step was already saved: the caller must stop.
 */
export async function checkpoint(db: Queryable, params: CheckpointParams): Promise<WrittenCheckpoint | null> {
  const output = params.status === "completed" ? encodeText(params.output) : null;
  const error = params.status === "failed" ? encodeText(params.error) : null;
  const { rows } = await db.query<{ seq: number; output: unknown }>(sql("checkpoint"), [
    params.runId,
    params.fencingToken,
    params.seq,
    params.name,
    params.kind,
    params.status,
    output,
    error,
    params.workerId ?? null,
  ]);
  return rows[0] ? { encodedOutput: rows[0].output } : null;
}

export interface AttemptRecord {
  /** Attempts used so far. */
  readonly attempts: number;
  readonly lastError: SerializedError;
  readonly lastFailedAt: Date;
}

/** Failed attempts per step sequence number, for steps that have any. */
export async function loadAttempts(db: Queryable, runId: string): Promise<Map<number, AttemptRecord>> {
  const { rows } = await db.query<{ seq: number; attempt: number; error: unknown; failed_at: Date }>(sql("load_attempts"), [
    runId,
  ]);
  return new Map(
    rows.map((row) => [
      row.seq,
      { attempts: row.attempt, lastError: decode(row.error) as SerializedError, lastFailedAt: row.failed_at },
    ]),
  );
}

/** Records a failed attempt of a step. Returns the attempt number, or null when the lease is gone. */
export async function recordAttempt(
  db: Queryable,
  params: Guard & { readonly seq: number; readonly error: SerializedError },
): Promise<number | null> {
  const { rows } = await db.query<{ attempt: number }>(sql("record_attempt"), [
    params.runId,
    params.fencingToken,
    params.seq,
    encodeText(params.error),
    params.workerId ?? null,
  ]);
  return rows[0]?.attempt ?? null;
}
