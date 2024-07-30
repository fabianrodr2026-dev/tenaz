import { ACCOUNTS, EXPECT_CANCELLED, expectedOutput, INITIAL_BALANCE, LINEAR_RETRY, type Delivery } from "@tenaz/chaos-workloads";
import { decode, nextFireAfter, type Queryable } from "@tenaz/core";
import { inspect, isDeepStrictEqual } from "node:util";

/** The invariants from design section 4.1 that apply to the workloads checked so far. */
export type Invariant = "I1" | "I2" | "I3" | "I4" | "I5" | "I6" | "I7" | "I8" | "I9" | "I10";

export interface Violation {
  readonly invariant: Invariant;
  readonly runId?: string;
  readonly detail: string;
}

export interface CheckStats {
  /** Runs the harness saw start() accept. */
  readonly accepted: number;
  readonly runs: number;
  readonly byStatus: Record<string, number>;
  readonly checkpoints: number;
  readonly claims: number;
  readonly recoveries: number;
  readonly leaseLost: number;
  readonly deliveries: number;
  readonly duplicateDeliveries: number;
  /** Transfers applied in the chaos bank (I5). */
  readonly transfers: number;
  /** Runs started by cron schedules (I8). */
  readonly scheduledRuns: number;
  /** Failed attempts that were retried (I10). */
  readonly retriedAttempts: number;
}

export interface CheckReport {
  readonly ok: boolean;
  readonly violations: Violation[];
  readonly stats: CheckStats;
}

export interface CheckInput {
  readonly db: Queryable;
  /** Every request the recording mock received. */
  readonly deliveries: readonly Delivery[];
  /** The value the mock applied for each idempotency key. */
  readonly applied: ReadonlyMap<string, number>;
  /** Every run id that start() returned. Each must still exist (I1: no lost runs). */
  readonly acceptedRunIds?: readonly string[];
}

const FINAL = new Set(["succeeded", "failed", "cancelled"]);
const MOCK_CALL = /^call-\d+$/;

interface RunRow {
  id: string;
  status: string;
  workflow_name: string;
  input: unknown;
  output: unknown;
  claims: number;
  recoveries: number;
}
interface EventRow {
  run_id: string;
  type: string;
  seq: number | null;
  fencing_token: string | null;
}
interface StepRow {
  run_id: string;
  seq: number;
  name: string;
  kind: string;
  status: string;
  output: unknown;
  wake_at: Date | null;
  completed_at: Date | null;
}

/** Reads the whole database and the mock's log after the faults stop, and lists every broken invariant. */
export async function checkInvariants(input: CheckInput): Promise<CheckReport> {
  const { db } = input;
  const runs = (
    await db.query<RunRow>("select id, status, workflow_name, input, output, claims, recoveries from tenaz.runs order by created_at, id")
  ).rows;
  const events = (
    await db.query<EventRow>(
      `select run_id, type, seq, fencing_token from tenaz.history
       where type in ('run_claimed', 'step_completed', 'step_failed', 'lease_lost')
       order by run_id, id`,
    )
  ).rows;
  const steps = (
    await db.query<StepRow>(
      "select run_id, seq, name, kind, status, output, wake_at, completed_at from tenaz.steps order by run_id, seq",
    )
  ).rows;

  const violations: Violation[] = [];
  const workflowOf = new Map(runs.map((r) => [r.id, r.workflow_name]));

  for (const runId of new Set(input.acceptedRunIds ?? [])) {
    if (!workflowOf.has(runId)) {
      violations.push({ invariant: "I1", runId, detail: "the run was accepted but is missing from the database" });
    }
  }

  for (const run of runs) {
    if (!FINAL.has(run.status)) {
      violations.push({ invariant: "I1", runId: run.id, detail: `the run is ${run.status}, not in a final state` });
      continue;
    }
    const expected = expectedOutput(run.workflow_name, decode(run.input));
    if (expected === undefined) continue;
    if (expected === EXPECT_CANCELLED) {
      if (run.status !== "cancelled") {
        violations.push({ invariant: "I4", runId: run.id, detail: `the run ended ${run.status}; it was cancelled, so it must end cancelled` });
      }
      continue;
    }
    if (run.status !== "succeeded") {
      violations.push({ invariant: "I4", runId: run.id, detail: `the run ended ${run.status}; an undisturbed run succeeds` });
    } else if (!isDeepStrictEqual(decode(run.output), expected)) {
      violations.push({
        invariant: "I4",
        runId: run.id,
        detail: `output ${inspect(decode(run.output))} differs from the undisturbed ${inspect(expected)}`,
      });
    }
  }

  const eventsByRun = groupBy(events, (e) => e.run_id);
  // Pending steps (a sleep or wait the run never finished, e.g. it was cancelled) have no save event yet.
  const stepKeys = new Set(steps.filter((s) => s.status !== "pending").map((s) => `${s.run_id}:${s.seq}`));
  const savedEvents = new Set<string>();
  for (const [runId, runEvents] of eventsByRun) {
    let token: string | null = null;
    const saves = new Map<number, number>();
    for (const event of runEvents) {
      if (event.type === "run_claimed") {
        token = event.fencing_token;
      } else if ((event.type === "step_completed" || event.type === "step_failed") && event.seq !== null) {
        const count = (saves.get(event.seq) ?? 0) + 1;
        saves.set(event.seq, count);
        savedEvents.add(`${runId}:${event.seq}`);
        if (count === 2) {
          violations.push({ invariant: "I2", runId, detail: `step ${event.seq} was saved more than once` });
        }
        if (event.fencing_token !== token) {
          violations.push({
            invariant: "I3",
            runId,
            detail: `step ${event.seq} was saved with token ${event.fencing_token ?? "none"} while the run's token was ${token ?? "none"}`,
          });
        }
      }
    }
  }
  for (const key of stepKeys) {
    if (!savedEvents.has(key)) {
      violations.push({ invariant: "I2", runId: key.slice(0, key.lastIndexOf(":")), detail: `checkpoint ${key} has no history event` });
    }
  }

  for (const step of steps) {
    if (step.kind !== "sleep" || step.status !== "completed" || !step.wake_at || !step.completed_at) continue;
    if (step.completed_at < step.wake_at) {
      violations.push({
        invariant: "I9",
        runId: step.run_id,
        detail: `sleep ${step.seq} completed at ${step.completed_at.toISOString()}, before its wake time ${step.wake_at.toISOString()}`,
      });
    }
  }

  const delivered = new Set(input.deliveries.filter((d) => !d.failed).map((d) => d.key));
  for (const step of steps) {
    if (step.status !== "completed" || !MOCK_CALL.test(step.name)) continue;
    if (workflowOf.get(step.run_id) !== "chaos.linear") continue;
    const key = `${step.run_id}:${step.seq}`;
    if (!delivered.has(key)) {
      violations.push({ invariant: "I6", runId: step.run_id, detail: `${key} was never delivered to the service` });
      continue;
    }
    const saved = decode(step.output);
    const applied = input.applied.get(key);
    if (applied !== saved) {
      violations.push({
        invariant: "I6",
        runId: step.run_id,
        detail: `${key}: the service applied ${String(applied)} but the checkpoint saved ${inspect(saved)}`,
      });
    }
  }

  // A cancelled run releases exactly what it reserved (its cleanup ran once, and only when needed).
  for (const run of runs) {
    if (run.workflow_name !== "chaos.cancellable") continue;
    const names = new Set(steps.filter((s) => s.run_id === run.id && s.status === "completed").map((s) => s.name));
    if (names.has("reserve") !== names.has("release")) {
      violations.push({ invariant: "I4", runId: run.id, detail: `reserve saved: ${names.has("reserve")}, release saved: ${names.has("release")}` });
    }
  }

  const transfers = await checkTransfers(db, runs, violations);
  await checkSignals(db, steps, violations);
  const scheduledRuns = await checkSchedules(db, violations);
  const retriedAttempts = await checkRetryDelays(db, violations);

  const byStatus: Record<string, number> = {};
  for (const run of runs) byStatus[run.status] = (byStatus[run.status] ?? 0) + 1;

  return {
    ok: violations.length === 0,
    violations,
    stats: {
      accepted: new Set(input.acceptedRunIds ?? []).size,
      runs: runs.length,
      byStatus,
      checkpoints: steps.length,
      claims: sum(runs.map((r) => r.claims)),
      recoveries: sum(runs.map((r) => r.recoveries)),
      leaseLost: events.filter((e) => e.type === "lease_lost").length,
      deliveries: input.deliveries.length,
      duplicateDeliveries: input.deliveries.filter((d) => d.duplicate).length,
      retriedAttempts,
      transfers,
      scheduledRuns,
    },
  };
}

/** I5: the bank's total never changes, and each succeeded transfer was applied exactly once (others never). */
async function checkTransfers(db: Queryable, runs: readonly RunRow[], violations: Violation[]): Promise<number> {
  const exists = await db.query<{ ok: boolean }>("select to_regclass('chaos.transfer_log') is not null as ok");
  if (!exists.rows[0]?.ok) return 0;

  const total = await db.query<{ total: string }>("select coalesce(sum(balance), 0)::text as total from chaos.accounts");
  const expectedTotal = ACCOUNTS * INITIAL_BALANCE;
  if (Number(total.rows[0]?.total) !== expectedTotal) {
    violations.push({ invariant: "I5", detail: `total balance is ${total.rows[0]?.total ?? "?"}, expected ${expectedTotal}` });
  }

  const log = await db.query<{ run_id: string; n: number }>("select run_id, count(*)::int as n from chaos.transfer_log group by run_id");
  const applied = new Map(log.rows.map((r) => [r.run_id, r.n]));
  for (const run of runs) {
    if (run.workflow_name !== "chaos.transfer") continue;
    const times = applied.get(run.id) ?? 0;
    applied.delete(run.id);
    const expected = run.status === "succeeded" ? 1 : 0;
    if (times !== expected) {
      violations.push({
        invariant: "I5",
        runId: run.id,
        detail: `the transfer was applied ${times} times; a ${run.status} run applies it ${expected} times`,
      });
    }
  }
  for (const [runId, times] of applied) {
    violations.push({ invariant: "I5", runId, detail: `${times} transfers were applied for a run that does not exist` });
  }
  return log.rows.reduce((sum, r) => sum + r.n, 0);
}

/**
 * I7: each signal is consumed at most once, by one completed wait step that saved its payload; no wait step
 * takes two signals; and no wait timed out while a signal for it sat there unconsumed.
 */
async function checkSignals(db: Queryable, steps: readonly StepRow[], violations: Violation[]): Promise<void> {
  const signals = (
    await db.query<{ id: string; run_id: string; name: string; payload: unknown; consumed_by_seq: number | null; created_at: Date }>(
      "select id, run_id, name, payload, consumed_by_seq, created_at from tenaz.signals order by run_id, created_at",
    )
  ).rows;
  const stepByKey = new Map(steps.map((s) => [`${s.run_id}:${s.seq}`, s]));

  const consumedBy = new Map<string, number>();
  for (const signal of signals) {
    if (signal.consumed_by_seq === null) continue;
    const key = `${signal.run_id}:${signal.consumed_by_seq}`;
    consumedBy.set(key, (consumedBy.get(key) ?? 0) + 1);
    const step = stepByKey.get(key);
    if (!step || step.kind !== "wait" || step.status !== "completed") {
      violations.push({ invariant: "I7", runId: signal.run_id, detail: `signal ${signal.id} was consumed by step ${signal.consumed_by_seq}, which is not a completed wait` });
    } else if (!isDeepStrictEqual(step.output, signal.payload)) {
      violations.push({ invariant: "I7", runId: signal.run_id, detail: `wait ${step.seq} saved a different value than signal ${signal.id} carried` });
    }
  }
  for (const [key, count] of consumedBy) {
    if (count > 1) {
      violations.push({ invariant: "I7", runId: key.slice(0, key.lastIndexOf(":")), detail: `wait ${key} consumed ${count} signals` });
    }
  }

  for (const step of steps) {
    if (step.kind !== "wait" || step.status !== "completed" || step.output !== null || !step.wake_at) continue;
    const missed = signals.find(
      (s) => s.run_id === step.run_id && s.name === step.name && s.consumed_by_seq === null && s.created_at < step.wake_at!,
    );
    if (missed) {
      violations.push({ invariant: "I7", runId: step.run_id, detail: `wait ${step.seq} timed out although signal ${missed.id} had arrived` });
    }
  }
}

/**
 * I8: exactly one run per schedule slot. The unique idempotency key sched:<id>:<slot> already rules out two runs
 * for a slot; this checks that every slot is a real slot of the pattern and that slots only move forward.
 */
async function checkSchedules(db: Queryable, violations: Violation[]): Promise<number> {
  const runs = (
    await db.query<{ id: string; idempotency_key: string }>("select id, idempotency_key from tenaz.runs where idempotency_key like 'sched:%'")
  ).rows;
  const schedules = new Map(
    (await db.query<{ id: string; cron: string; timezone: string }>("select id, cron, timezone from tenaz.schedules")).rows.map((s) => [s.id, s]),
  );
  const slots = new Map<string, { runId: string; slot: Date }[]>();
  for (const run of runs) {
    const [, scheduleId, ...rest] = run.idempotency_key.split(":");
    const slot = new Date(rest.join(":"));
    if (!scheduleId || Number.isNaN(slot.getTime())) {
      violations.push({ invariant: "I8", runId: run.id, detail: `unreadable schedule key ${run.idempotency_key}` });
      continue;
    }
    const list = slots.get(scheduleId) ?? [];
    list.push({ runId: run.id, slot });
    slots.set(scheduleId, list);
  }
  for (const [scheduleId, fired] of slots) {
    const schedule = schedules.get(scheduleId);
    if (!schedule) continue;
    fired.sort((a, b) => a.slot.getTime() - b.slot.getTime());
    for (const [index, { runId, slot }] of fired.entries()) {
      if (nextFireAfter(schedule.cron, schedule.timezone, new Date(slot.getTime() - 1)).getTime() !== slot.getTime()) {
        violations.push({ invariant: "I8", runId, detail: `${slot.toISOString()} is not a slot of "${schedule.cron}"` });
      }
      const previous = fired[index - 1];
      if (previous && slot.getTime() === previous.slot.getTime()) {
        violations.push({ invariant: "I8", runId, detail: `slot ${slot.toISOString()} fired twice` });
      }
    }
  }
  return runs.length;
}

/**
 * I10: a retry never starts before the backoff allows. With jitter, the delay after attempt n is between half and
 * all of initial × factor^(n−1), so the next attempt (or the saved result) comes at least half of that later.
 */
async function checkRetryDelays(db: Queryable, violations: Violation[]): Promise<number> {
  const rows = (
    await db.query<{ run_id: string; seq: number; attempt: number; failed_at: Date; completed_at: Date | null }>(
      `select a.run_id, a.seq, a.attempt, a.failed_at, s.completed_at
       from tenaz.step_attempts a
       join tenaz.runs r on r.id = a.run_id and r.workflow_name = 'chaos.linear'
       left join tenaz.steps s on s.run_id = a.run_id and s.seq = a.seq and s.status = 'completed'
       order by a.run_id, a.seq, a.attempt`,
    )
  ).rows;
  const shortest = (attempt: number) => (LINEAR_RETRY.backoff.initial * LINEAR_RETRY.backoff.factor ** (attempt - 1)) / 2;
  const toleranceMs = 2;
  rows.forEach((row, i) => {
    const next = rows[i + 1];
    const sameStep = next && next.run_id === row.run_id && next.seq === row.seq;
    const nextAt = sameStep ? next.failed_at : row.completed_at;
    if (!nextAt) return;
    const gap = nextAt.getTime() - row.failed_at.getTime();
    if (gap + toleranceMs < shortest(row.attempt)) {
      violations.push({
        invariant: "I10",
        runId: row.run_id,
        detail: `step ${row.seq} retried ${gap} ms after attempt ${row.attempt} failed; the backoff allows no less than ${shortest(row.attempt)} ms`,
      });
    }
  });
  return rows.length;
}

function groupBy<T>(items: readonly T[], key: (item: T) => string): Map<string, T[]> {
  const groups = new Map<string, T[]>();
  for (const item of items) {
    const k = key(item);
    const list = groups.get(k);
    if (list) list.push(item);
    else groups.set(k, [item]);
  }
  return groups;
}

function sum(values: readonly number[]): number {
  return values.reduce((a, b) => a + b, 0);
}
