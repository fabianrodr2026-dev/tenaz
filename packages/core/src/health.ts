import type { Queryable } from "./db.ts";
import type { RunStatus } from "./runs.ts";
import { sql } from "./sql.ts";

export interface QueueHealth {
  /** Unfinished runs by queue and status. */
  readonly depth: { readonly queue: string; readonly status: RunStatus; readonly count: number }[];
  /** Per queue: how long the oldest run a worker could claim now has been waiting. */
  readonly oldestPending: { readonly queue: string; readonly seconds: number }[];
  /** Live and dead rows of each tenaz table, and when autovacuum last cleaned it. */
  readonly tables: { readonly table: string; readonly live: number; readonly dead: number; readonly lastAutovacuum: Date | null }[];
  /** Age of the oldest open transaction in the database. Long ones stop dead rows being cleaned up (design 7.1). */
  readonly oldestTransactionSeconds: number;
}

/** The queue-health numbers for metrics and the console (design 6.4). */
export async function queueHealth(db: Queryable): Promise<QueueHealth> {
  const [depth, oldest, tables, transaction] = await Promise.all([
    db.query<{ queue: string; status: RunStatus; count: number }>(sql("queue_depth")),
    db.query<{ queue: string; seconds: number }>(sql("oldest_pending")),
    db.query<{ table: string; live: string; dead: string; last_autovacuum: Date | null }>(sql("table_stats")),
    db.query<{ seconds: number }>(sql("oldest_transaction")),
  ]);
  return {
    depth: depth.rows,
    oldestPending: oldest.rows,
    tables: tables.rows.map((t) => ({ table: t.table, live: Number(t.live), dead: Number(t.dead), lastAutovacuum: t.last_autovacuum })),
    oldestTransactionSeconds: transaction.rows[0]?.seconds ?? 0,
  };
}
