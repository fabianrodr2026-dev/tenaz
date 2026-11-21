import { inTransaction, isUuid, type Connectable } from "./db.ts";
import type { RunStatus } from "./runs.ts";
import { sql } from "./sql.ts";

export interface RetryResult {
  /** False when the run had not failed; nothing changed. */
  readonly retried: boolean;
  readonly status: RunStatus;
  /** The first step that runs again: the last failed one. Null when no step had failed (e.g. too many recoveries). */
  readonly fromSeq: number | null;
}

/**
 * Retries a failed run from its last checkpoint (design 3.8): forgets the last failed step and everything saved
 * after it, and puts the run back to pending. Earlier steps replay from their checkpoints. Null when the run does
 * not exist. A parent whose child failed needs the child retried first.
 */
export async function retryRun(pool: Connectable, params: { readonly runId: string }): Promise<RetryResult | null> {
  if (!isUuid(params.runId)) return null;
  return inTransaction(pool, async (client) => {
    const run = (await client.query<{ status: RunStatus }>(sql("lock_run"), [params.runId])).rows[0];
    if (!run) return null;
    if (run.status !== "failed") return { retried: false, status: run.status, fromSeq: null };

    const fromSeq = (await client.query<{ seq: number | null }>(sql("last_failed_step"), [params.runId])).rows[0]?.seq ?? null;
    if (fromSeq !== null) await client.query(sql("clear_steps_from"), [params.runId, fromSeq]);
    await client.query(sql("reset_failed_run"), [params.runId, fromSeq]);
    return { retried: true, status: "pending", fromSeq };
  });
}
