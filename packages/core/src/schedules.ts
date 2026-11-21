import { Cron } from "croner";
import { decode, encodeText } from "./codec.ts";
import { inTransaction, isUuid, requireName, type Connectable, type Queryable } from "./db.ts";
import { sql } from "./sql.ts";

export interface ScheduleRecord {
  readonly id: string;
  readonly tenantId: string;
  readonly namespace: string;
  readonly name: string;
  readonly cron: string;
  readonly timezone: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  readonly input: unknown;
  readonly queue: string;
  readonly priority: number;
  readonly nextFireAt: Date;
  readonly paused: boolean;
  readonly lastFiredAt: Date | null;
  readonly createdAt: Date;
}

export interface ScheduleKey {
  readonly tenantId: string;
  readonly namespace: string;
  readonly name: string;
}

export interface UpsertScheduleParams extends ScheduleKey {
  /** Five fields (minute first), or six with seconds first. */
  readonly cron: string;
  /** IANA time zone the pattern is read in. Defaults to UTC. */
  readonly timezone?: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  readonly input: unknown;
  readonly queue?: string;
  readonly priority?: number;
  /** Leave out to keep a replaced schedule's current state. */
  readonly paused?: boolean;
}

export interface FiredSchedule {
  readonly scheduleId: string;
  readonly name: string;
  /** The slot that fired; part of the run's idempotency key. */
  readonly slot: Date;
  readonly runId: string;
  /** False when that slot's run already existed. */
  readonly created: boolean;
}

/**
 * The first slot of a cron pattern strictly after `after`, read in `timezone` (design 3.9).
 * Throws TypeError for a pattern or time zone that cannot be read, or one that never fires again.
 */
export function nextFireAfter(pattern: string, timezone: string, after: Date): Date {
  let next: Date | null;
  try {
    next = new Cron(pattern, { timezone, paused: true }).nextRun(after);
  } catch (error) {
    throw new TypeError(`Cannot read the cron pattern "${pattern}" in time zone "${timezone}": ${(error as Error).message}`, {
      cause: error,
    });
  }
  if (!next) throw new TypeError(`The cron pattern "${pattern}" never fires after ${after.toISOString()}`);
  return next;
}

interface ScheduleRow {
  id: string;
  tenant_id: string;
  namespace: string;
  name: string;
  cron: string;
  timezone: string;
  workflow_name: string;
  workflow_version: string;
  input: unknown;
  queue: string;
  priority: number;
  next_fire_at: Date;
  paused: boolean;
  last_fired_at: Date | null;
  created_at: Date;
}

function toRecord(row: ScheduleRow): ScheduleRecord {
  return {
    id: row.id,
    tenantId: row.tenant_id,
    namespace: row.namespace,
    name: row.name,
    cron: row.cron,
    timezone: row.timezone,
    workflowName: row.workflow_name,
    workflowVersion: row.workflow_version,
    input: decode(row.input),
    queue: row.queue,
    priority: row.priority,
    nextFireAt: row.next_fire_at,
    paused: row.paused,
    lastFiredAt: row.last_fired_at,
    createdAt: row.created_at,
  };
}

export async function upsertSchedule(db: Queryable, params: UpsertScheduleParams): Promise<ScheduleRecord> {
  requireName(params.name, "Schedule name");
  requireName(params.workflowName, "Workflow name");
  requireName(params.workflowVersion, "Workflow version");
  const timezone = params.timezone ?? "UTC";
  const priority = params.priority ?? 0;
  if (!Number.isInteger(priority)) throw new TypeError("Priority must be an integer");
  const nextFireAt = nextFireAfter(params.cron, timezone, new Date());
  const { rows } = await db.query<ScheduleRow>(sql("upsert_schedule"), [
    params.tenantId,
    params.namespace,
    params.name,
    params.cron,
    timezone,
    params.workflowName,
    params.workflowVersion,
    encodeText(params.input),
    params.queue ?? "default",
    priority,
    nextFireAt,
    params.paused ?? null,
  ]);
  return toRecord(rows[0]!);
}

export async function getSchedule(db: Queryable, key: ScheduleKey): Promise<ScheduleRecord | null> {
  const { rows } = await db.query<ScheduleRow>(sql("get_schedule"), [key.tenantId, key.namespace, key.name]);
  return rows[0] ? toRecord(rows[0]) : null;
}

export async function listSchedules(db: Queryable, scope: Omit<ScheduleKey, "name">): Promise<ScheduleRecord[]> {
  const { rows } = await db.query<ScheduleRow>(sql("list_schedules"), [scope.tenantId, scope.namespace]);
  return rows.map(toRecord);
}

export async function getScheduleById(db: Queryable, id: string): Promise<ScheduleRecord | null> {
  if (!isUuid(id)) return null;
  const { rows } = await db.query<ScheduleRow>(sql("get_schedule_by_id"), [id]);
  return rows[0] ? toRecord(rows[0]) : null;
}

/** Every schedule of every tenant, with the tenant's name, for operators. */
export async function listAllSchedules(db: Queryable): Promise<(ScheduleRecord & { readonly tenantName: string })[]> {
  const { rows } = await db.query<ScheduleRow & { tenant_name: string }>(sql("list_all_schedules"));
  return rows.map((row) => ({ ...toRecord(row), tenantName: row.tenant_name }));
}

export async function deleteSchedule(db: Queryable, key: ScheduleKey): Promise<boolean> {
  const { rows } = await db.query(sql("delete_schedule"), [key.tenantId, key.namespace, key.name]);
  return rows.length > 0;
}

/** Pauses or resumes a schedule. Resuming fires next at the first slot after now. Null when it does not exist. */
export async function setSchedulePaused(
  db: Queryable,
  params: ScheduleKey & { readonly paused: boolean },
): Promise<ScheduleRecord | null> {
  const current = await getSchedule(db, params);
  if (!current) return null;
  const next = params.paused ? null : nextFireAfter(current.cron, current.timezone, new Date());
  const { rows } = await db.query<ScheduleRow>(sql("set_schedule_paused"), [params.tenantId, params.namespace, params.name, params.paused, next]);
  return rows[0] ? toRecord(rows[0]) : null;
}

/**
 * One scheduler tick (design 3.9), in one transaction: for each due schedule, start the run for its slot with the
 * idempotency key sched:<id>:<slot>, then move the schedule to the first slot after now. Slots missed while
 * nothing ticked fire once. Any worker may tick at any time.
 */
export async function runSchedulerTick(pool: Connectable, options: { readonly limit?: number } = {}): Promise<FiredSchedule[]> {
  return inTransaction(pool, async (client) => {
    const due = (
      await client.query<Omit<ScheduleRow, "paused" | "last_fired_at" | "created_at"> & { db_now: Date }>(sql("due_schedules"), [
        options.limit ?? 50,
      ])
    ).rows;

    const fired: FiredSchedule[] = [];
    for (const schedule of due) {
      const slot = schedule.next_fire_at;
      const idempotencyKey = `sched:${schedule.id}:${slot.toISOString()}`;
      const created = await client.query<{ id: string }>(sql("start_run"), [
        schedule.tenant_id,
        schedule.namespace,
        schedule.queue,
        schedule.workflow_name,
        schedule.workflow_version,
        JSON.stringify(schedule.input),
        idempotencyKey,
        schedule.priority,
        null,
      ]);
      let runId = created.rows[0]?.id;
      if (!runId) {
        runId = (await client.query<{ id: string }>(sql("find_run_by_key"), [schedule.tenant_id, schedule.namespace, idempotencyKey]))
          .rows[0]!.id;
      }

      let next: Date = slot;
      let exhausted = false;
      try {
        next = nextFireAfter(schedule.cron, schedule.timezone, schedule.db_now > slot ? schedule.db_now : slot);
      } catch {
        exhausted = true; // the pattern never fires again: pause the schedule rather than fire this slot for ever
      }
      await client.query(sql("advance_schedule"), [schedule.id, next, slot, exhausted]);
      fired.push({ scheduleId: schedule.id, name: schedule.name, slot, runId, created: created.rows.length > 0 });
    }
    return fired;
  });
}
