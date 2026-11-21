import { getRun } from "@tenaz/core";
import { useTestDatabase, waitFor } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { defineWorkflow, RunNotFoundError, silentLogger, Tenaz, type Workflow } from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 12 });

let tenaz: Tenaz;
beforeAll(() => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "signal-tests", logger: silentLogger });
});
afterAll(async () => {
  await tenaz.close();
});

function work(workflows: Workflow<never, unknown>[]): string {
  const queue = `q-${randomUUID()}`;
  void tenaz.worker({ queue, workflows, pollMs: 50, reaperMs: 100 }).run();
  return queue;
}

const statusOf = async (id: string) => (await getRun(db.pool, id))?.status;

const approval = defineWorkflow({ name: "approval", version: "1" }, async (ctx) => {
  const decision = await ctx.waitForEvent<{ approved: boolean; by: string }>("decision");
  return decision ? `${decision.approved ? "approved" : "rejected"} by ${decision.by}` : "no answer";
});

describe("ctx.waitForEvent", () => {
  it("waits without a lease until the signal arrives", async () => {
    const run = await tenaz.start(approval, null, { queue: work([approval]) });
    await waitFor(async () => ((await statusOf(run.id)) === "waiting" ? true : undefined), { what: "the run to wait" });
    expect((await getRun(db.pool, run.id))?.leaseOwner).toBeNull();

    expect(await tenaz.signal(run.id, "decision", { approved: true, by: "Ana" })).toMatchObject({ duplicate: false });
    expect(await run.result({ timeoutMs: 10_000 })).toBe("approved by Ana");
    expect((await getRun(db.pool, run.id))?.claims).toBe(2);
  });

  it("takes a signal that arrived before the run started waiting", async () => {
    const queue = `q-${randomUUID()}`;
    const run = await tenaz.start(approval, null, { queue });
    await tenaz.signal(run.id, "decision", { approved: false, by: "Ben" });
    void tenaz.worker({ queue, workflows: [approval], pollMs: 50 }).run();
    expect(await run.result({ timeoutMs: 10_000 })).toBe("rejected by Ben");
    expect((await getRun(db.pool, run.id))?.claims).toBe(1);
  });

  it("returns null when the timeout passes first", async () => {
    const impatient = defineWorkflow({ name: "impatient", version: "1" }, async (ctx) => {
      const answer = await ctx.waitForEvent("decision", { timeout: "300ms" });
      return answer ?? "timed out";
    });
    const run = await tenaz.start(impatient, null, { queue: work([impatient]) });
    expect(await run.result({ timeoutMs: 10_000 })).toBe("timed out");
  });

  it("waits until a deadline given as a date", async () => {
    const deadline = defineWorkflow({ name: "deadline", version: "1" }, async (ctx, input: { until: Date }) =>
      (await ctx.waitForEvent("decision", { until: input.until })) ?? "past the deadline",
    );
    const run = await tenaz.start(deadline, { until: new Date(Date.now() + 300) }, { queue: work([deadline]) });
    expect(await run.result({ timeoutMs: 10_000 })).toBe("past the deadline");
  });

  it("delivers a deduplicated signal once, and successive waits get signals in order", async () => {
    const collector = defineWorkflow({ name: "collector", version: "1" }, async (ctx) => {
      const first = await ctx.waitForEvent<string>("item");
      const second = await ctx.waitForEvent<string>("item", { timeout: "600ms" });
      const third = await ctx.waitForEvent<string>("item", { timeout: "200ms" });
      return [first, second, third];
    });
    const queue = `q-${randomUUID()}`;
    const run = await tenaz.start(collector, null, { queue });
    await tenaz.signal(run.id, "item", "a", { dedupKey: "evt-a" });
    expect(await tenaz.signal(run.id, "item", "a again", { dedupKey: "evt-a" })).toMatchObject({ duplicate: true });
    await tenaz.signal(run.id, "item", "b", { dedupKey: "evt-b" });
    void tenaz.worker({ queue, workflows: [collector], pollMs: 50 }).run();
    expect(await run.result({ timeoutMs: 10_000 })).toEqual(["a", "b", null]);
  });

  it("picks up a signal that came while another branch was busy", async () => {
    const busy = defineWorkflow({ name: "busy", version: "1" }, async (ctx) => {
      const [answer] = await Promise.all([
        ctx.waitForEvent<string>("ping"),
        ctx.step("work", () => new Promise((resolve) => setTimeout(resolve, 600))),
      ]);
      return answer;
    });
    const run = await tenaz.start(busy, null, { queue: work([busy]) });
    await waitFor(async () => ((await statusOf(run.id)) === "running" ? true : undefined));
    await new Promise((resolve) => setTimeout(resolve, 100));
    await tenaz.signal(run.id, "ping", "pong");
    expect(await run.result({ timeoutMs: 10_000 })).toBe("pong");
    expect((await getRun(db.pool, run.id))?.claims).toBe(1);
  });

  it("keeps the payload's types", async () => {
    const typed = defineWorkflow({ name: "typed", version: "1" }, async (ctx) => {
      const payload = await ctx.waitForEvent<{ when: Date; amount: bigint }>("paid");
      return payload && payload.when instanceof Date && typeof payload.amount === "bigint";
    });
    const queue = `q-${randomUUID()}`;
    const run = await tenaz.start(typed, null, { queue });
    await tenaz.signal(run.id, "paid", { when: new Date(), amount: 12_345n });
    void tenaz.worker({ queue, workflows: [typed], pollMs: 50 }).run();
    expect(await run.result({ timeoutMs: 10_000 })).toBe(true);
  });

  it("raises RunNotFoundError for an unknown run", async () => {
    await expect(tenaz.signal(randomUUID(), "x", null)).rejects.toBeInstanceOf(RunNotFoundError);
  });
});
