import { decode, encode, encodeText } from "./codec.ts";
import { inTransaction, type Connectable, type Queryable } from "./db.ts";
import type { SerializedError } from "./errors.ts";
import type { LeaseRef } from "./leases.ts";
import { FINAL_STATUSES, type RunStatus } from "./runs.ts";
import { sql } from "./sql.ts";
import { checkpoint } from "./steps.ts";
import { completeWaitEncoded, startWait } from "./waits.ts";

export type StartChildParams = LeaseRef & {
  readonly workerId?: string | null;
  readonly seq: number;
  readonly name: string;
  /** `<parentRunId>:<seq>`, so a replay finds the same run. */
  readonly idempotencyKey: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  readonly input: unknown;
  /** Defaults to the parent's queue. */
  readonly queue?: string | null;
  readonly priority?: number;
  /**
   * "wait" (ctx.child): the child is attached to the parent, the step waits for its result, and the child
   * wakes the parent when it finishes. "detach" (ctx.start): the step saves the new run's id and is done.
   */
  readonly mode: "wait" | "detach";
};

export type StartChildResult =
  | { readonly status: "started"; readonly childRunId: string; readonly created: boolean; readonly encodedOutput?: unknown }
  | { readonly status: "lease_lost" };

/** Starts a child run and saves the parent's step for it, in one transaction under the parent's lock. */
export async function startChild(pool: Connectable, params: StartChildParams): Promise<StartChildResult> {
  const input = encodeText(params.input);
  const lease = { runId: params.runId, fencingToken: params.fencingToken, workerId: params.workerId ?? null };
  return inTransaction(pool, async (client) => {
    const guard = await client.query(sql("lock_run_guarded"), [params.runId, params.fencingToken]);
    if (guard.rowCount === 0) return { status: "lease_lost" };

    const child = (
      await client.query<{ id: string; created: boolean }>(sql("start_child"), [
        params.runId,
        params.idempotencyKey,
        params.workflowName,
        params.workflowVersion,
        input,
        params.queue ?? null,
        params.priority ?? 0,
        params.mode === "wait",
      ])
    ).rows[0]!;

    if (params.mode === "wait") {
      await startWait(client, { ...lease, seq: params.seq, name: params.name, kind: "child", wakeAt: null });
      return { status: "started", childRunId: child.id, created: child.created };
    }
    const written = await checkpoint(client, {
      ...lease,
      seq: params.seq,
      name: params.name,
      kind: "step",
      status: "completed",
      output: child.id,
    });
    return { status: "started", childRunId: child.id, created: child.created, encodedOutput: written?.encodedOutput };
  });
}

export type CheckChildResult =
  | { readonly status: "succeeded"; readonly encodedOutput: unknown }
  | { readonly status: "failed"; readonly childStatus: RunStatus; readonly error: SerializedError }
  | { readonly status: "waiting" }
  | { readonly status: "lease_lost" };

/** Under the parent's lock: if the child has finished, complete (or fail) the parent's step with its result. */
export async function checkChild(
  pool: Connectable,
  params: LeaseRef & { readonly workerId?: string | null; readonly seq: number; readonly idempotencyKey: string },
): Promise<CheckChildResult> {
  return inTransaction(pool, async (client) => {
    const guard = await client.query(sql("lock_run_guarded"), [params.runId, params.fencingToken]);
    if (guard.rowCount === 0) return { status: "lease_lost" };

    const child = (
      await client.query<{ id: string; status: RunStatus; output: unknown; error: unknown }>(sql("find_child"), [
        params.runId,
        params.idempotencyKey,
      ])
    ).rows[0];
    if (!child) throw new Error(`Run ${params.runId} has no child with key ${params.idempotencyKey}`);
    if (!FINAL_STATUSES.has(child.status)) return { status: "waiting" };

    const wait = { ...params, onlyIfDue: false };
    if (child.status === "succeeded") {
      await completeWaitEncoded(client, wait, JSON.stringify(child.output));
      return { status: "succeeded", encodedOutput: child.output };
    }
    const error = (child.error === null ? null : decode(child.error)) as SerializedError | null;
    const failure: SerializedError = error ?? { name: "Error", message: `The child run was ${child.status}` };
    await client.query(sql("fail_wait"), [params.runId, params.fencingToken, params.seq, JSON.stringify(encode(failure)), params.workerId ?? null]);
    return { status: "failed", childStatus: child.status, error: failure };
  });
}

/** Wakes a run that is waiting, e.g. the parent of a run that just finished. True if it was waiting. */
export async function wakeRun(db: Queryable, runId: string, by: string): Promise<boolean> {
  const { rows } = await db.query(sql("wake_run"), [runId, by]);
  return rows.length > 0;
}
