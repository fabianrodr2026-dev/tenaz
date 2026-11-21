import { isUuid, type Queryable } from "./db.ts";
import { sql } from "./sql.ts";

export interface HistoryRecord {
  /** Order of events; ids only grow. */
  readonly id: string;
  readonly type: string;
  readonly seq: number | null;
  readonly fencingToken: bigint | null;
  readonly workerId: string | null;
  readonly data: Record<string, unknown> | null;
  readonly at: Date;
}

/** A run's history log, oldest first: claims, checkpoints, suspensions, wake-ups, recoveries, the finish. */
export async function getHistory(db: Queryable, runId: string): Promise<HistoryRecord[]> {
  if (!isUuid(runId)) return [];
  const { rows } = await db.query<{
    id: string;
    type: string;
    seq: number | null;
    fencing_token: string | null;
    worker_id: string | null;
    data: Record<string, unknown> | null;
    at: Date;
  }>(sql("run_history"), [runId]);
  return rows.map((row) => ({
    id: row.id,
    type: row.type,
    seq: row.seq,
    fencingToken: row.fencing_token === null ? null : BigInt(row.fencing_token),
    workerId: row.worker_id,
    data: row.data,
    at: row.at,
  }));
}

/** A tenant's id by name, or null. Unlike ensureTenant it never creates one. */
export async function findTenant(db: Queryable, name: string): Promise<string | null> {
  const { rows } = await db.query<{ id: string }>(sql("find_tenant"), [name]);
  return rows[0]?.id ?? null;
}
