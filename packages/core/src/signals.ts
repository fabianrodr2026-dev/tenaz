import { encodeText } from "./codec.ts";
import { inTransaction, isUuid, requireName, type Connectable } from "./db.ts";
import { recordHistory, type LeaseRef } from "./leases.ts";
import type { RunStatus } from "./runs.ts";
import { sql } from "./sql.ts";
import { completeWaitEncoded } from "./waits.ts";

export interface SendSignalParams {
  readonly runId: string;
  readonly name: string;
  readonly payload: unknown;
  /** A second signal with the same run, name and key is ignored (e.g. a webhook delivered twice). */
  readonly dedupKey?: string | null;
}

export interface SentSignal {
  readonly signalId: string;
  /** True when the dedup key had already been used; nothing new was stored. */
  readonly duplicate: boolean;
  /** The run's status after the signal: "pending" when it was waiting and has been woken. */
  readonly runStatus: RunStatus;
}

/**
 * Sends a signal to a run (design 3.7). Locks the run row first, then stores the signal and wakes the run
 * if it is waiting, all in one transaction. Null when the run does not exist.
 */
export async function sendSignal(pool: Connectable, params: SendSignalParams): Promise<SentSignal | null> {
  requireName(params.name, "Signal name");
  if (!isUuid(params.runId)) return null;
  const payload = encodeText(params.payload);
  const dedupKey = params.dedupKey ?? null;

  return inTransaction(pool, async (client) => {
    const run = (await client.query<{ id: string; queue: string; status: RunStatus }>(sql("lock_run"), [params.runId])).rows[0];
    if (!run) return null;

    const inserted = await client.query<{ id: string }>(sql("insert_signal"), [params.runId, params.name, payload, dedupKey]);
    if (!inserted.rows[0]) {
      const existing = await client.query<{ id: string }>(sql("find_signal_by_dedup"), [params.runId, params.name, dedupKey]);
      return { signalId: existing.rows[0]!.id, duplicate: true, runStatus: run.status };
    }
    const signalId = inserted.rows[0].id;
    await recordHistory(client, { runId: params.runId, type: "signal_received", data: { name: params.name, signalId, dedupKey } });

    const woke = await client.query(sql("wake_waiting_run"), [params.runId]);
    if (woke.rowCount === 0) return { signalId, duplicate: false, runStatus: run.status };
    await recordHistory(client, { runId: params.runId, type: "run_woken", data: { by: "signal", name: params.name } });
    await client.query(sql("notify_queue"), [run.queue]);
    return { signalId, duplicate: false, runStatus: "pending" };
  });
}

export type ConsumeResult =
  | { readonly status: "consumed"; readonly encodedPayload: unknown }
  | { readonly status: "timed_out" }
  | { readonly status: "waiting"; readonly wakeAt: Date | null; readonly dbNow: Date }
  | { readonly status: "lease_lost" };

type WaitLease = LeaseRef & { readonly workerId?: string | null; readonly seq: number };

/**
 * The receiving side of a signal (design 3.7): under the run's lock, give the oldest unconsumed signal of
 * this name to the wait step and complete it; or complete it with null when its timeout has passed.
 */
export async function consumeSignal(pool: Connectable, params: WaitLease & { readonly signal: string }): Promise<ConsumeResult> {
  return inTransaction(pool, async (client) => {
    const guard = await client.query(sql("lock_run_guarded"), [params.runId, params.fencingToken]);
    if (guard.rowCount === 0) return { status: "lease_lost" };

    const step = (
      await client.query<{ wake_at: Date | null; due: boolean; db_now: Date }>(sql("pending_wait_step"), [params.runId, params.seq])
    ).rows[0];
    if (!step) throw new Error(`Step ${params.seq} of run ${params.runId} is not a pending wait`);

    const signal = (await client.query<{ id: string; payload: unknown }>(sql("next_signal"), [params.runId, params.signal])).rows[0];
    if (signal) {
      await client.query(sql("mark_signal_consumed"), [signal.id, params.seq]);
      await completeWaitEncoded(client, { ...params, onlyIfDue: false }, JSON.stringify(signal.payload));
      await recordHistory(client, {
        runId: params.runId,
        type: "signal_consumed",
        seq: params.seq,
        fencingToken: params.fencingToken,
        workerId: params.workerId ?? null,
        data: { name: params.signal, signalId: signal.id },
      });
      return { status: "consumed", encodedPayload: signal.payload };
    }

    if (step.due) {
      await completeWaitEncoded(client, { ...params, onlyIfDue: false }, "null");
      return { status: "timed_out" };
    }
    return { status: "waiting", wakeAt: step.wake_at, dbNow: step.db_now };
  });
}

/**
 * Gives up the lease while the run waits for signals or children, unless one has already arrived or finished
 * (the lost-wakeup rule):
 * lock the run row first, then look for unconsumed signals in a new statement, which sees every signal
 * committed before the lock was granted. A sender that comes later finds the run waiting and wakes it.
 */
export async function suspendWaiting(
  pool: Connectable,
  params: LeaseRef & {
    readonly workerId?: string | null;
    readonly status: "sleeping" | "waiting";
    readonly wakeAt: Date | null;
    readonly signalNames: readonly string[];
    /** Idempotency keys of the children the run waits for (ctx.child). */
    readonly childKeys?: readonly string[];
    readonly reason: string;
  },
): Promise<"suspended" | "retry" | "cancel_requested" | "lease_lost"> {
  return inTransaction(pool, async (client) => {
    const guard = await client.query<{ cancel_requested: boolean }>(sql("lock_run_guarded"), [params.runId, params.fencingToken]);
    if (!guard.rows[0]) return "lease_lost";
    if (guard.rows[0].cancel_requested) return "cancel_requested";
    if (params.signalNames.length > 0) {
      const waiting = await client.query(sql("any_unconsumed_signal"), [params.runId, params.signalNames]);
      if ((waiting.rowCount ?? 0) > 0) return "retry";
    }
    if (params.childKeys && params.childKeys.length > 0) {
      const finished = await client.query(sql("any_finished_child"), [params.runId, params.childKeys]);
      if ((finished.rowCount ?? 0) > 0) return "retry";
    }
    const suspended = await client.query(sql("suspend_run"), [
      params.runId,
      params.fencingToken,
      params.status,
      params.wakeAt,
      null,
      params.workerId ?? null,
      params.reason,
    ]);
    return suspended.rowCount === 0 ? "lease_lost" : "suspended";
  });
}
