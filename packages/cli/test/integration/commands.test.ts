import { defineWorkflow, silentLogger, Tenaz } from "@tenaz/sdk";
import { useTestDatabase } from "@tenaz/testkit";
import { spawnSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { runCommand } from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 10 });

let tenaz: Tenaz;
let succeededId: string;
let failedId: string;
let waitingId: string;
let broken = true;
const queue = `q-${randomUUID()}`;

const ok = defineWorkflow({ name: "cli.ok", version: "1" }, async (ctx, n: number) => ctx.step("double", () => n * 2));
const flaky = defineWorkflow({ name: "cli.flaky", version: "1" }, async (ctx) =>
  ctx.step("call", () => {
    if (broken) throw new Error("service down");
    return "fine";
  }),
);
const waiter = defineWorkflow({ name: "cli.waiter", version: "1" }, async (ctx) => ctx.waitForEvent<string>("go"));

beforeAll(async () => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "cli-tests", logger: silentLogger });
  void tenaz.worker({ queue, workflows: [ok, flaky, waiter], pollMs: 50 }).run();
  const a = await tenaz.start(ok, 21, { queue });
  const b = await tenaz.start(flaky, null, { queue });
  const c = await tenaz.start(waiter, null, { queue });
  await a.result({ timeoutMs: 10_000 });
  await b.result({ timeoutMs: 10_000 }).catch(() => undefined);
  [succeededId, failedId, waitingId] = [a.id, b.id, c.id];
  for (let i = 0; i < 100 && (await tenaz.getRun(waitingId))?.status !== "waiting"; i++) {
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  await tenaz.schedule("nightly", ok, 1, { cron: "0 3 * * *", queue });
});
afterAll(async () => {
  await tenaz.close();
});

const run = (args: string[]) => runCommand(args, { db: db.pool });

describe("tenaz CLI", () => {
  it("lists runs, newest first, with filters", async () => {
    const all = await run(["list"]);
    expect(all.code).toBe(0);
    expect(all.lines[0]).toMatch(/^ID\s+WORKFLOW\s+STATUS/);
    expect(all.lines.join("\n")).toContain(succeededId);

    const failed = await run(["list", "--status", "failed", "--json"]);
    const rows = JSON.parse(failed.lines.join("\n")) as { id: string; status: string }[];
    expect(rows.map((r) => r.id)).toEqual([failedId]);
    expect(rows[0]?.status).toBe("failed");

    const byWorkflow = await run(["list", "--workflow", "cli.ok", "--limit", "5"]);
    expect(byWorkflow.lines).toHaveLength(2);
  });

  it("inspects a run with its steps", async () => {
    const out = await run(["inspect", succeededId]);
    expect(out.code).toBe(0);
    const text = out.lines.join("\n");
    expect(text).toContain("cli.ok@1");
    expect(text).toContain("succeeded");
    expect(text).toMatch(/1\s+step\s+double\s+completed\s+42/);

    const json = JSON.parse((await run(["inspect", failedId, "--json"])).lines.join("\n")) as { run: { error: { message: string } }; attempts: number };
    expect(json.run.error.message).toContain("service down");
    expect(json.attempts).toBe(1);
  });

  it("prints a run's history in order", async () => {
    const out = await run(["history", succeededId]);
    const types = out.lines.slice(1).map((line) => line.split(/\s+/)[1]);
    expect(types).toEqual(["run_created", "run_claimed", "step_completed", "run_succeeded"]);
  });

  it("retries a failed run", async () => {
    broken = false;
    const out = await run(["retry", failedId]);
    expect(out.lines[0]).toContain("retried from step 1");
    expect(await tenaz.result(failedId, { timeoutMs: 10_000 })).toBe("fine");
    expect((await run(["retry", failedId])).lines[0]).toContain("not failed");
  });

  it("sends a signal and cancels a run", async () => {
    const signalled = await run(["signal", waitingId, "go", "--payload", '"now"', "--dedup-key", "k1"]);
    expect(signalled.lines[0]).toContain("signal go sent");
    expect(await tenaz.result(waitingId, { timeoutMs: 10_000 })).toBe("now");

    const other = await tenaz.start(waiter, null, { queue });
    const cancelled = await run(["cancel", other.id, "--reason", "testing"]);
    expect(cancelled.lines[0]).toContain("cancellation requested");
    await expect(tenaz.result(other.id, { timeoutMs: 10_000 })).rejects.toMatchObject({ status: "cancelled" });
  });

  it("lists, pauses and resumes schedules", async () => {
    const list = await run(["schedules", "--tenant", "cli-tests"]);
    expect(list.lines.join("\n")).toMatch(/nightly\s+0 3 \* \* \*\s+UTC\s+cli\.ok@1/);
    expect((await run(["schedules", "pause", "nightly", "--tenant", "cli-tests"])).lines[0]).toContain("paused");
    expect((await tenaz.getSchedule("nightly"))?.paused).toBe(true);
    expect((await run(["schedules", "resume", "nightly", "--tenant", "cli-tests"])).lines[0]).toContain("resumed");
  });

  it("explains mistakes with a non-zero exit code", async () => {
    expect((await run([])).code).toBe(2);
    expect((await run(["inspect"])).code).toBe(2);
    expect((await run(["frobnicate"])).code).toBe(2);
    const missing = await run(["inspect", randomUUID()]);
    expect(missing).toMatchObject({ code: 1, lines: [expect.stringContaining("not found") as string] });
    expect((await run(["schedules", "--tenant", "nobody"])).code).toBe(1);
  });

  it("runs as a command", () => {
    const main = fileURLToPath(new URL("../../src/main.ts", import.meta.url));
    const result = spawnSync(process.execPath, [main, "list", "--status", "succeeded", "--json", "--database-url", db.url], { encoding: "utf8" });
    expect(result.status).toBe(0);
    const rows = JSON.parse(result.stdout) as { status: string }[];
    expect(rows.length).toBeGreaterThan(0);
    expect(rows.every((r) => r.status === "succeeded")).toBe(true);
  });
});
