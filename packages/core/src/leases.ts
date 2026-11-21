import { encodeText } from "./codec.ts";
import { canConnect, inTransaction, type Queryable } from "./db.ts";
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
  const { rows } = await db.query<{ id: string; status: "pending" | "failed"; recoveries: number; parent_run_id: string | null }>(
    sql("reaper"),
    [options.limit ?? 100],
  );
  for (const row of rows) {
    if (row.status === "failed" && row.parent_run_id) await db.query(sql("wake_run"), [row.parent_run_id, "child " + row.id]);
  }
  return rows.map((row) => ({ runId: row.id, status: row.status, recoveries: row.recoveries }));
}

/**
 * Moves a run to its final state. False means the caller no longer holds the lease. A child's waiting parent is
 * woken in the same transaction, with the parent locked first (design 3.7: parents before children).
 */
export async function finishRun(db: Queryable, params: FinishParams): Promise<boolean> {
  const output = params.status === "succeeded" ? encodeText(params.output) : null;
  const error = params.status === "succeeded" ? null : encodeText(params.error);
  const values = [params.runId, params.fencingToken, params.status, output, error, params.workerId ?? null];

  if (!canConnect(db)) {
    const { rows } = await db.query<{ id: string; parent_run_id: string | null }>(sql("finish_run"), values);
    const finished = rows[0];
    if (!finished) return false;
    if (finished.parent_run_id) await db.query(sql("wake_run"), [finished.parent_run_id, `child ${params.runId}`]);
    return true;
  }
  return inTransaction(db, async (client) => {
    const parent = (await client.query<{ parent_run_id: string | null }>(sql("run_parent"), [params.runId])).rows[0]?.parent_run_id ?? null;
    if (parent) await client.query(sql("lock_run"), [parent]);
    const { rows } = await client.query(sql("finish_run"), values);
    if (rows.length === 0) return false;
    if (parent) await client.query(sql("wake_run"), [parent, `child ${params.runId}`]);
    return true;
  });
}

/** Wakes waiting runs whose child has finished or whose signal has arrived, in case a wake-up was lost. */
export async function wakeStrandedRuns(db: Queryable, options: { readonly limit?: number } = {}): Promise<string[]> {
  const { rows } = await db.query<{ id: string }>(sql("wake_stranded"), [options.limit ?? 100]);
  return rows.map((r) => r.id);
}

export type SuspendParams = LeaseRef & {
  readonly workerId?: string | null;
  readonly status: "sleeping" | "waiting";
  /** Why, for the history log: "retry", "sleep", "signal", "child". */
  readonly reason: string;
} & ({ readonly delayMs: number } | { readonly wakeAt: Date | null });

/**
 * Releases the lease while the run waits. It becomes claimable again at the wake time, or when a waker
 * sets it to pending. Returns the wake time, or null when the caller no longer holds the lease.
 */
export async function suspendRun(db: Queryable, params: SuspendParams): Promise<{ availableAt: Date | null } | null> {
  const wakeAt = "wakeAt" in params ? params.wakeAt : null;
  const delayMs = "delayMs" in params ? params.delayMs : null;
  const { rows } = await db.query<{ id: string; available_at: Date | null }>(sql("suspend_run"), [
    params.runId,
    params.fencingToken,
    params.status,
    wakeAt,
    delayMs,
    params.workerId ?? null,
    params.reason,
  ]);
  return rows[0] ? { availableAt: rows[0].available_at } : null;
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
