import { getRun, loadSteps } from "@tenaz/core";
import { useTestDatabase, waitFor } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { RunFailedError} from "../../src/index.ts";
import { defineWorkflow, silentLogger, Tenaz, type Workflow } from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 12 });

let tenaz: Tenaz;
beforeAll(() => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "sleep-tests", logger: silentLogger });
});
afterAll(async () => {
  await tenaz.close();
});

function work(workflows: Workflow<never, unknown>[]): string {
  const queue = `q-${randomUUID()}`;
  void tenaz.worker({ queue, workflows, pollMs: 50, reaperMs: 100 }).run();
  return queue;
}

/** Sleep steps never complete before their wake time, by database time (invariant I9). */
async function expectNoEarlyTimers(runId: string): Promise<void> {
  const { rows } = await db.pool.query<{ early: boolean }>(
    "select completed_at < wake_at as early from tenaz.steps where run_id = $1 and kind = 'sleep'",
    [runId],
  );
  expect(rows.length).toBeGreaterThan(0);
  expect(rows.every((r) => r.early === false)).toBe(true);
}

describe("ctx.sleep", () => {
  it("gives up the lease while it sleeps and carries on afterwards", async () => {
    const nap = defineWorkflow({ name: "nap", version: "1" }, async (ctx) => {
      const before = await ctx.step("before", () => "a");
      await ctx.sleep("nap", "400ms");
      const after = await ctx.step("after", () => "b");
      return before + after;
    });
    const run = await tenaz.start(nap, null, { queue: work([nap]) });

    const sleeping = await waitFor(async () => {
      const r = await getRun(db.pool, run.id);
      return r?.status === "sleeping" ? r : undefined;
    }, { what: "the run to sleep" });
    expect(sleeping.leaseOwner).toBeNull();
    const pending = (await loadSteps(db.pool, run.id)).find((s) => s.name === "nap");
    expect(pending).toMatchObject({ kind: "sleep", status: "pending" });
    expect(pending?.wakeAt?.getTime()).toBe(sleeping.availableAt?.getTime());

    expect(await run.result({ timeoutMs: 10_000 })).toBe("ab");
    expect((await getRun(db.pool, run.id))?.claims).toBe(2);
    await expectNoEarlyTimers(run.id);
  });

  it("does not suspend for a time already past", async () => {
    const past = defineWorkflow({ name: "past", version: "1" }, async (ctx) => {
      await ctx.sleepUntil("already", new Date(Date.now() - 60_000));
      await ctx.sleep("zero", 0);
      return "done";
    });
    const run = await tenaz.start(past, null, { queue: work([past]) });
    expect(await run.result({ timeoutMs: 10_000 })).toBe("done");
    expect((await getRun(db.pool, run.id))?.claims).toBe(1);
  });

  it("goes back to sleep when the run is woken early, and never fires early", async () => {
    const early = defineWorkflow({ name: "early", version: "1" }, async (ctx) => {
      await ctx.sleep("long-nap", "1500ms");
      return "rested";
    });
    const run = await tenaz.start(early, null, { queue: work([early]) });
    await waitFor(async () => ((await getRun(db.pool, run.id))?.status === "sleeping" ? true : undefined));
    await db.pool.query("update tenaz.runs set status = 'pending', available_at = now() where id = $1", [run.id]);
    await waitFor(async () => ((await getRun(db.pool, run.id))?.claims === 2 ? true : undefined));
    await waitFor(async () => ((await getRun(db.pool, run.id))?.status === "sleeping" ? true : undefined));

    expect(await run.result({ timeoutMs: 10_000 })).toBe("rested");
    expect((await getRun(db.pool, run.id))?.claims).toBe(3);
    await expectNoEarlyTimers(run.id);
  });

  it("finishes a sleep in place while another branch is still working", async () => {
    const both = defineWorkflow({ name: "both", version: "1" }, async (ctx) => {
      const [, work] = await Promise.all([
        ctx.sleep("short", "150ms"),
        ctx.step("slow", () => new Promise<string>((resolve) => setTimeout(() => resolve("worked"), 700))),
      ]);
      return work;
    });
    const run = await tenaz.start(both, null, { queue: work([both]) });
    expect(await run.result({ timeoutMs: 10_000 })).toBe("worked");
    expect((await getRun(db.pool, run.id))?.claims).toBe(1);
    await expectNoEarlyTimers(run.id);
  });

  it("sleeps until the earliest of several parallel timers", async () => {
    const pair = defineWorkflow({ name: "pair", version: "1" }, async (ctx) => {
      await Promise.all([ctx.sleep("short", "200ms"), ctx.sleep("long", "700ms")]);
      return "both done";
    });
    const run = await tenaz.start(pair, null, { queue: work([pair]) });
    const firstWake = await waitFor(async () => {
      const r = await getRun(db.pool, run.id);
      return r?.status === "sleeping" ? r.availableAt : undefined;
    });
    const steps = await loadSteps(db.pool, run.id);
    expect(firstWake?.getTime()).toBe(steps.find((s) => s.name === "short")?.wakeAt?.getTime());

    expect(await run.result({ timeoutMs: 10_000 })).toBe("both done");
    await expectNoEarlyTimers(run.id);
  });

  it("still suspends when the workflow catches the suspension", async () => {
    const swallow = defineWorkflow({ name: "swallow", version: "1" }, async (ctx) => {
      try {
        await ctx.sleep("nap", "200ms");
      } catch {
        return "swallowed";
      }
      return "slept";
    });
    const run = await tenaz.start(swallow, null, { queue: work([swallow]) });
    expect(await run.result({ timeoutMs: 10_000 })).toBe("slept");
  });

  it("fails the run for a duration it cannot read", async () => {
    const bad = defineWorkflow({ name: "bad-sleep", version: "1" }, async (ctx) => ctx.sleep("nap", "a while"));
    const run = await tenaz.start(bad, null, { queue: work([bad]) });
    const error = (await run.result({ timeoutMs: 10_000 }).catch((e: unknown) => e)) as RunFailedError;
    expect(error.error).toMatchObject({ name: "TypeError" });
  });
});
