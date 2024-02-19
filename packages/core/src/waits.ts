import { encode, encodeText } from "./codec.ts";
import type { Queryable } from "./db.ts";
import type { SerializedError } from "./errors.ts";
import type { LeaseRef } from "./leases.ts";
import { sql } from "./sql.ts";

export type WaitKind = "sleep" | "wait" | "child";

export type StartWaitParams = LeaseRef & {
  readonly workerId?: string | null;
  readonly seq: number;
  readonly name: string;
  readonly kind: WaitKind;
} & ({ readonly delayMs: number } | { readonly wakeAt: Date | null });

export interface StartedWait {
  /** When the wait times out, in database time. Null: no timeout. */
  readonly wakeAt: Date | null;
  /** The wake time has already passed. */
  readonly due: boolean;
  /** The database clock when the step was saved, to line up local timers with it. */
  readonly dbNow: Date;
}

/** Saves the pending step of a sleep, signal wait or child. Null when the caller no longer holds the lease. */
export async function startWait(db: Queryable, params: StartWaitParams): Promise<StartedWait | null> {
  const wakeAt = "wakeAt" in params ? params.wakeAt : null;
  const delayMs = "delayMs" in params ? params.delayMs : null;
  const { rows } = await db.query<{ wake_at: Date | null; due: boolean; db_now: Date }>(sql("start_wait"), [
    params.runId,
    params.fencingToken,
    params.seq,
    params.name,
    params.kind,
    wakeAt,
    delayMs,
    params.workerId ?? null,
  ]);
  const row = rows[0];
  return row ? { wakeAt: row.wake_at, due: row.due, dbNow: row.db_now } : null;
}

export type CompleteWaitResult =
  | { readonly status: "completed" | "not_due"; readonly dbNow: Date }
  | { readonly status: "lease_lost" };

/**
 * Completes a pending wait step with its output. With `onlyIfDue` (sleeps) it does nothing before the wake
 * time, by database time.
 */
export async function completeWait(
  db: Queryable,
  params: LeaseRef & { readonly workerId?: string | null; readonly seq: number; readonly output: unknown; readonly onlyIfDue: boolean },
): Promise<CompleteWaitResult> {
  return completeWaitEncoded(db, params, encodeText(params.output));
}

/**
 * Fails a pending wait step: a child that failed, or a wait interrupted by cancellation. Replay throws the
 * same error again. Returns false when the lease is gone.
 */
export async function failWait(
  db: Queryable,
  params: LeaseRef & { readonly workerId?: string | null; readonly seq: number; readonly error: SerializedError },
): Promise<boolean> {
  const { rows } = await db.query<{ owned: number }>(sql("fail_wait"), [
    params.runId,
    params.fencingToken,
    params.seq,
    JSON.stringify(encode(params.error)),
    params.workerId ?? null,
  ]);
  return (rows[0]?.owned ?? 0) > 0;
}

/** completeWait with an output that is already encoded, e.g. a signal's stored payload. */
export async function completeWaitEncoded(
  db: Queryable,
  params: LeaseRef & { readonly workerId?: string | null; readonly seq: number; readonly onlyIfDue: boolean },
  encodedOutput: string,
): Promise<CompleteWaitResult> {
  const { rows } = await db.query<{ owned: number; completed: number; db_now: Date }>(sql("complete_wait"), [
    params.runId,
    params.fencingToken,
    params.seq,
    encodedOutput,
    params.onlyIfDue,
    params.workerId ?? null,
  ]);
  const row = rows[0]!;
  if (row.owned === 0) return { status: "lease_lost" };
  return { status: row.completed > 0 ? "completed" : "not_due", dbNow: row.db_now };
}
