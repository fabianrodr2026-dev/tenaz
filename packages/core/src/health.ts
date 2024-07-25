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

/** Queue depth, oldest claimable run, dead rows and the oldest transaction as Prometheus gauges (design 6.4). */
export function renderHealth(health: QueueHealth): string {
  const label = (value: string) => value.replace(/\\/g, "\\\\").replace(/"/g, '\\"').replace(/\n/g, "\\n");
  const num = (value: number) => (Number.isInteger(value) ? String(value) : String(Number(value.toPrecision(15))));
  const lines = [
    "# HELP tenaz_queue_depth Unfinished runs, by queue and status.",
    "# TYPE tenaz_queue_depth gauge",
    ...health.depth.map((d) => `tenaz_queue_depth{queue="${label(d.queue)}",status="${d.status}"} ${d.count}`),
    "# HELP tenaz_queue_oldest_pending_seconds How long the oldest claimable run of a queue has waited for a worker.",
    "# TYPE tenaz_queue_oldest_pending_seconds gauge",
    ...health.oldestPending.map((q) => `tenaz_queue_oldest_pending_seconds{queue="${label(q.queue)}"} ${num(q.seconds)}`),
    "# HELP tenaz_dead_tuples Dead rows in a tenaz table; they pile up when cleanup is blocked.",
    "# TYPE tenaz_dead_tuples gauge",
    ...health.tables.map((t) => `tenaz_dead_tuples{table="${label(t.table)}"} ${t.dead}`),
    "# HELP tenaz_live_tuples Live rows in a tenaz table.",
    "# TYPE tenaz_live_tuples gauge",
    ...health.tables.map((t) => `tenaz_live_tuples{table="${label(t.table)}"} ${t.live}`),
    "# HELP tenaz_oldest_transaction_seconds Age of the oldest open transaction in the database.",
    "# TYPE tenaz_oldest_transaction_seconds gauge",
    `tenaz_oldest_transaction_seconds ${num(health.oldestTransactionSeconds)}`,
  ];
  return lines.map((line) => `${line}
`).join("");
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
