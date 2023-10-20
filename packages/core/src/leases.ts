import { encodeText } from "./codec.ts";
import type { Queryable } from "./db.ts";
import type { SerializedError } from "./errors.ts";
import { sql } from "./sql.ts";

export interface LeaseRef {
  readonly runId: string;
  readonly fencingToken: bigint;
}

export interface HeartbeatResult {
  readonly runId: string;
  readonly cancelRequested: boolean;
}

export interface ReapedRun {
  readonly runId: string;
  /** "pending" when the run will be retried, "failed" when it ran out of recoveries. */
  readonly status: "pending" | "failed";
  readonly recoveries: number;
}

export type FinishParams = LeaseRef & { readonly workerId?: string | null } & (
    | { readonly status: "succeeded"; readonly output: unknown }
    | { readonly status: "failed" | "cancelled"; readonly error: SerializedError }
  );

/** Extends the leases a worker still holds. Runs missing from the result are lost and must stop. */
export async function heartbeat(
  db: Queryable,
  params: { readonly runs: readonly LeaseRef[]; readonly leaseMs: number },
): Promise<HeartbeatResult[]> {
  if (params.runs.length === 0) return [];
  const { rows } = await db.query<{ id: string; cancel_requested: boolean }>(sql("heartbeat"), [
    params.runs.map((r) => r.runId),
    params.runs.map((r) => r.fencingToken),
    params.leaseMs,
  ]);
  return rows.map((row) => ({ runId: row.id, cancelRequested: row.cancel_requested }));
}

/** Recovers runs whose lease expired. Any worker may call it, as often as it likes. */
export async function reapExpiredLeases(db: Queryable, options: { readonly limit?: number } = {}): Promise<ReapedRun[]> {
  const { rows } = await db.query<{ id: string; status: "pending" | "failed"; recoveries: number }>(sql("reaper"), [
    options.limit ?? 100,
  ]);
  return rows.map((row) => ({ runId: row.id, status: row.status, recoveries: row.recoveries }));
}

/** Moves a run to its final state. False means the caller no longer holds the lease. */
export async function finishRun(db: Queryable, params: FinishParams): Promise<boolean> {
  const output = params.status === "succeeded" ? encodeText(params.output) : null;
  const error = params.status === "succeeded" ? null : encodeText(params.error);
  const { rows } = await db.query(sql("finish_run"), [
    params.runId,
    params.fencingToken,
    params.status,
    output,
    error,
    params.workerId ?? null,
  ]);
  return rows.length > 0;
}

/** Gives a run back as pending without counting a recovery. False means the lease was already gone. */
export async function releaseRun(db: Queryable, params: LeaseRef & { readonly workerId?: string | null }): Promise<boolean> {
  const { rows } = await db.query(sql("release_run"), [params.runId, params.fencingToken, params.workerId ?? null]);
  return rows.length > 0;
}

export interface HistoryEvent {
  readonly runId: string;
  readonly type: string;
  readonly seq?: number | null;
  readonly fencingToken?: bigint | null;
  readonly workerId?: string | null;
  readonly data?: Record<string, unknown> | null;
}

/** Adds an informational event to a run's history. */
export async function recordHistory(db: Queryable, event: HistoryEvent): Promise<void> {
  await db.query(sql("record_history"), [
    event.runId,
    event.type,
    event.seq ?? null,
    event.fencingToken ?? null,
    event.workerId ?? null,
    event.data ? JSON.stringify(event.data) : null,
  ]);
}
