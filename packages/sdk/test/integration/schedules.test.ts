import { useTestDatabase, waitFor } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { defineWorkflow, silentLogger, Tenaz } from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 12 });

let tenaz: Tenaz;
beforeAll(() => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "schedule-tests", logger: silentLogger });
});
afterAll(async () => {
  await tenaz.close();
});

const tick = defineWorkflow({ name: "tick", version: "1" }, async (ctx, input: { label: string }) => ctx.step("say", () => input.label));

const scheduledRuns = async (scheduleId: string) =>
  (
    await db.pool.query<{ status: string; output: unknown }>(
      "select status, output from tenaz.runs where idempotency_key like $1 order by created_at",
      [`sched:${scheduleId}:%`],
    )
  ).rows;

describe("scheduled runs", () => {
  it("are started by workers on the cron pattern, and stop when paused", async () => {
    const queue = `q-${randomUUID()}`;
    const schedule = await tenaz.schedule("every-second", tick, { label: "hello" }, { cron: "* * * * * *", queue });
    void tenaz.worker({ queue, workflows: [tick], pollMs: 50, reaperMs: 100 }).run();

    await waitFor(async () => ((await scheduledRuns(schedule.id)).filter((r) => r.status === "succeeded").length >= 2 ? true : undefined), {
      timeoutMs: 15_000,
      what: "two scheduled runs",
    });
    expect((await scheduledRuns(schedule.id))[0]).toMatchObject({ status: "succeeded", output: "hello" });

    await tenaz.pauseSchedule("every-second");
    await new Promise((resolve) => setTimeout(resolve, 300));
    const count = (await scheduledRuns(schedule.id)).length;
    await new Promise((resolve) => setTimeout(resolve, 1_500));
    expect((await scheduledRuns(schedule.id)).length).toBe(count);

    expect((await tenaz.listSchedules()).find((s) => s.name === "every-second")?.paused).toBe(true);
    await tenaz.resumeSchedule("every-second");
    expect(await tenaz.deleteSchedule("every-second")).toBe(true);
  });
});
