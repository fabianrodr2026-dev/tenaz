import { useTestDatabase } from "@tenaz/testkit";
import { beforeAll, describe, expect, it } from "vitest";
import {
  deleteSchedule,
  ensureTenant,
  getRun,
  getSchedule,
  listSchedules,
  runSchedulerTick,
  setSchedulePaused,
  upsertSchedule,
  type UpsertScheduleParams,
} from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 12 });

let tenantId: string;
beforeAll(async () => {
  tenantId = await ensureTenant(db.pool, "schedule-tests");
});

const params = (overrides: Partial<UpsertScheduleParams> = {}): UpsertScheduleParams => ({
  tenantId,
  namespace: "default",
  name: "report",
  cron: "0 9 * * *",
  timezone: "America/Bogota",
  workflowName: "monthly.report",
  workflowVersion: "1",
  input: { kind: "monthly" },
  ...overrides,
});

async function makeDue(id: string, at = "now() - interval '1 second'"): Promise<void> {
  await db.pool.query(`update tenaz.schedules set next_fire_at = ${at} where id = $1`, [id]);
}

const runsFor = async (scheduleId: string) =>
  (
    await db.pool.query<{ id: string; idempotency_key: string; queue: string; priority: number }>(
      "select id, idempotency_key, queue, priority from tenaz.runs where idempotency_key like $1 order by idempotency_key",
      [`sched:${scheduleId}:%`],
    )
  ).rows;

describe("schedules", () => {
  it("creates a schedule with its next fire time, and updates it in place", async () => {
    const created = await upsertSchedule(db.pool, params({ name: "upsert" }));
    expect(created.nextFireAt.getTime()).toBeGreaterThan(Date.now());
    expect(created).toMatchObject({ name: "upsert", cron: "0 9 * * *", paused: false, queue: "default" });

    const updated = await upsertSchedule(db.pool, params({ name: "upsert", cron: "*/5 * * * *", input: { kind: "often" } }));
    expect(updated.id).toBe(created.id);
    expect(updated).toMatchObject({ cron: "*/5 * * * *", input: { kind: "often" } });
    expect(updated.nextFireAt.getTime() - Date.now()).toBeLessThanOrEqual(5 * 60_000);
  });

  it("refuses a cron pattern it cannot read", async () => {
    await expect(upsertSchedule(db.pool, params({ name: "bad", cron: "whenever" }))).rejects.toThrow(TypeError);
  });

  it("fires a due schedule once and moves it to the next slot", async () => {
    const schedule = await upsertSchedule(db.pool, params({ name: "due", queue: "reports", priority: 3 }));
    await makeDue(schedule.id, "'2024-03-12T14:00:00Z'");
    const fired = await runSchedulerTick(db.pool);
    const mine = fired.filter((f) => f.scheduleId === schedule.id);
    expect(mine).toHaveLength(1);
    expect(mine[0]?.slot.toISOString()).toBe("2024-03-12T14:00:00.000Z");

    const runs = await runsFor(schedule.id);
    expect(runs).toEqual([
      { id: mine[0]?.runId, idempotency_key: `sched:${schedule.id}:2024-03-12T14:00:00.000Z`, queue: "reports", priority: 3 },
    ]);
    expect((await getRun(db.pool, runs[0]!.id))?.input).toEqual({ kind: "monthly" });

    const after = await getSchedule(db.pool, { tenantId, namespace: "default", name: "due" });
    expect(after?.nextFireAt.getTime()).toBeGreaterThan(Date.now());
    expect(after?.lastFiredAt?.toISOString()).toBe("2024-03-12T14:00:00.000Z");
  });

  it("fires missed slots once, then jumps to the next future slot", async () => {
    const schedule = await upsertSchedule(db.pool, params({ name: "missed", cron: "* * * * *" }));
    await makeDue(schedule.id, "now() - interval '2 hours'");
    await runSchedulerTick(db.pool);
    expect(await runsFor(schedule.id)).toHaveLength(1);
    expect((await getSchedule(db.pool, { tenantId, namespace: "default", name: "missed" }))?.nextFireAt.getTime()).toBeGreaterThan(Date.now());
  });

  it("starts exactly one run per slot when several schedulers tick at once", async () => {
    const schedule = await upsertSchedule(db.pool, params({ name: "race" }));
    await makeDue(schedule.id);
    await Promise.all(Array.from({ length: 6 }, () => runSchedulerTick(db.pool)));
    expect(await runsFor(schedule.id)).toHaveLength(1);
  });

  it("does not fire while paused, and resumes from now", async () => {
    const schedule = await upsertSchedule(db.pool, params({ name: "paused", cron: "* * * * *" }));
    await setSchedulePaused(db.pool, { tenantId, namespace: "default", name: "paused", paused: true });
    await makeDue(schedule.id, "now() - interval '1 day'");
    await runSchedulerTick(db.pool);
    expect(await runsFor(schedule.id)).toEqual([]);

    const resumed = await setSchedulePaused(db.pool, { tenantId, namespace: "default", name: "paused", paused: false });
    expect(resumed?.paused).toBe(false);
    expect(resumed?.nextFireAt.getTime()).toBeGreaterThan(Date.now());
  });

  it("lists and deletes schedules", async () => {
    await upsertSchedule(db.pool, params({ name: "to-delete" }));
    expect((await listSchedules(db.pool, { tenantId, namespace: "default" })).map((s) => s.name)).toContain("to-delete");
    expect(await deleteSchedule(db.pool, { tenantId, namespace: "default", name: "to-delete" })).toBe(true);
    expect(await getSchedule(db.pool, { tenantId, namespace: "default", name: "to-delete" })).toBeNull();
    expect(await deleteSchedule(db.pool, { tenantId, namespace: "default", name: "to-delete" })).toBe(false);
  });
});
