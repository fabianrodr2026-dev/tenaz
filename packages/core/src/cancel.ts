import { isUuid, type Queryable } from "./db.ts";
import type { LeaseRef } from "./leases.ts";
import { FINAL_STATUSES, type RunStatus } from "./runs.ts";
import { sql } from "./sql.ts";

export interface CancelResult {
  /** False when the run had already finished. */
  readonly requested: boolean;
  /** The run's status afterwards: a sleeping or waiting run is now pending, for a worker to cancel it. */
  readonly status: RunStatus;
}

/**
 * Asks a run, and the children it waits for, to cancel (design 3.8). A worker delivers the cancellation at the
 * run's next step boundary. Null when the run does not exist.
 */
export async function requestCancel(
  db: Queryable,
  params: { readonly runId: string; readonly reason?: string | null },
): Promise<CancelResult | null> {
  if (!isUuid(params.runId)) return null;
  const before = (await db.query<{ status: RunStatus }>(sql("run_status"), [params.runId])).rows[0];
  if (!before) return null;
  if (FINAL_STATUSES.has(before.status)) return { requested: false, status: before.status };

  const { rows } = await db.query<{ id: string; status: RunStatus }>(sql("request_cancel"), [params.runId, params.reason ?? null]);
  const self = rows.find((r) => r.id === params.runId);
  if (self) return { requested: true, status: self.status };
  const after = (await db.query<{ status: RunStatus }>(sql("run_status"), [params.runId])).rows[0];
  return { requested: after !== undefined && !FINAL_STATUSES.has(after.status), status: after?.status ?? before.status };
}

/** Whether the lease holder's run has been asked to cancel. Null when the lease is gone. */
export async function isCancelRequested(db: Queryable, lease: LeaseRef): Promise<boolean | null> {
  const { rows } = await db.query<{ cancel_requested: boolean }>(sql("cancel_requested"), [lease.runId, lease.fencingToken]);
  return rows[0]?.cancel_requested ?? null;
}
