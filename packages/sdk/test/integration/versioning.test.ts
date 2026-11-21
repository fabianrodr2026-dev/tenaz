import { claimRuns, ensureTenant, getRun, loadSteps, reapExpiredLeases, startRun, type ClaimedRun } from "@tenaz/core";
import { useTestDatabase, waitFor } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { beforeAll, describe, expect, it } from "vitest";
import { defineWorkflow, executeRun, silentLogger, WorkflowRegistry, type Workflow } from "../../src/index.ts";

const db = useTestDatabase();

let tenantId: string;
beforeAll(async () => {
  tenantId = await ensureTenant(db.pool, "versioning-tests");
});

const NAME = "invoice";

/** Starts a run of `NAME` v1 and claims it. */
async function startAndClaim(queue: string): Promise<ClaimedRun> {
  await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: NAME, workflowVersion: "1", input: null });
  const [run] = await claimRuns(db.pool, { queue, limit: 1, workerId: randomUUID(), leaseMs: 30_000, workflows: [{ name: NAME, version: "1" }] });
  return run!;
}

const deps = (workflow: Workflow<never, unknown>) => ({ db: db.pool, workerId: randomUUID(), registry: new WorkflowRegistry([workflow]), logger: silentLogger });

/** What a deploy does to a run in flight: the old worker stops, a new one with new code takes the run over. */
async function takeOver(run: ClaimedRun, queue: string): Promise<ClaimedRun> {
  await db.pool.query("update tenaz.runs set lease_expires_at = now() - interval '1 second' where id = $1", [run.id]);
  await reapExpiredLeases(db.pool);
  const [again] = await claimRuns(db.pool, { queue, limit: 1, workerId: randomUUID(), leaseMs: 30_000, workflows: [{ name: NAME, version: "1" }] });
  return again!;
}

const names = async (runId: string) => (await loadSteps(db.pool, runId)).map((s) => `${s.kind}:${s.name}`);

describe("ctx.patched", () => {
  it("takes the new path in a new run, and remembers it on replay", async () => {
    const seen: boolean[] = [];
    const hold = Promise.withResolvers<string>();
    let block = true;
    const patched = defineWorkflow({ name: NAME, version: "1" }, async (ctx) => {
      const usesTax = await ctx.patched("add-tax");
      seen.push(usesTax);
      const total = usesTax ? await ctx.step("total-with-tax", () => 119) : await ctx.step("total", () => 100);
      await ctx.step("hold", () => (block ? hold.promise : "go"));
      return total;
    });
    const queue = `q-${randomUUID()}`;
    const run = await startAndClaim(queue);
    const first = executeRun(run, deps(patched));
    await waitFor(() => (seen.length === 1 ? true : undefined));
    block = false;
    expect(await executeRun(await takeOver(run, queue), deps(patched))).toBe("succeeded");
    hold.resolve("late");
    await first;

    expect(seen).toEqual([true, true]);
    expect((await getRun(db.pool, run.id))?.output).toBe(119);
    expect(await names(run.id)).toEqual(["patch:add-tax", "step:total-with-tax", "step:hold"]);
  });

  it("keeps a run that started before the patch on the old path", async () => {
    const hold = Promise.withResolvers<string>();
    let block = true;
    const before = defineWorkflow({ name: NAME, version: "1" }, async (ctx) => {
      const total = await ctx.step("total", () => 100);
      await ctx.step("hold", () => (block ? hold.promise : "go"));
      return total;
    });
    const seen: boolean[] = [];
    const after = defineWorkflow({ name: NAME, version: "1" }, async (ctx) => {
      const usesTax = await ctx.patched("add-tax");
      seen.push(usesTax);
      const total = usesTax ? await ctx.step("total-with-tax", () => 119) : await ctx.step("total", () => 100);
      await ctx.step("hold", () => (block ? hold.promise : "go"));
      return total;
    });

    const queue = `q-${randomUUID()}`;
    const run = await startAndClaim(queue);
    const oldWorker = executeRun(run, deps(before));
    await waitFor(async () => ((await loadSteps(db.pool, run.id)).length === 1 ? true : undefined));
    block = false;
    expect(await executeRun(await takeOver(run, queue), deps(after))).toBe("succeeded");
    hold.resolve("late");
    await oldWorker;

    expect(seen).toEqual([false]);
    expect((await getRun(db.pool, run.id))?.output).toBe(100);
    expect(await names(run.id)).toEqual(["step:total", "step:hold"]);
  });
});

describe("ctx.deprecatePatch", () => {
  it("accepts the saved marker once the old path is gone, and does nothing in new runs", async () => {
    const hold = Promise.withResolvers<string>();
    let block = true;
    const patched = defineWorkflow({ name: NAME, version: "1" }, async (ctx) => {
      const total = (await ctx.patched("add-tax")) ? await ctx.step("total-with-tax", () => 119) : await ctx.step("total", () => 100);
      await ctx.step("hold", () => (block ? hold.promise : "go"));
      return total;
    });
    const cleanedUp = defineWorkflow({ name: NAME, version: "1" }, async (ctx) => {
      await ctx.deprecatePatch("add-tax");
      const total = await ctx.step("total-with-tax", () => 119);
      await ctx.step("hold", () => "go");
      return total;
    });

    const queue = `q-${randomUUID()}`;
    const run = await startAndClaim(queue);
    const oldWorker = executeRun(run, deps(patched));
    await waitFor(async () => ((await loadSteps(db.pool, run.id)).length === 2 ? true : undefined));
    block = false;
    expect(await executeRun(await takeOver(run, queue), deps(cleanedUp))).toBe("succeeded");
    hold.resolve("late");
    await oldWorker;
    expect(await names(run.id)).toEqual(["patch:add-tax", "step:total-with-tax", "step:hold"]);

    const fresh = await startAndClaim(`q-${randomUUID()}`);
    expect(await executeRun(fresh, deps(cleanedUp))).toBe("succeeded");
    expect(await names(fresh.id)).toEqual(["step:total-with-tax", "step:hold"]);
  });

  it("fails a run as non-deterministic when a patch is removed outright while runs still carry its marker", async () => {
    const hold = Promise.withResolvers<string>();
    const patched = defineWorkflow({ name: NAME, version: "1" }, async (ctx) => {
      if (await ctx.patched("add-tax")) await ctx.step("tax", () => 19);
      await ctx.step("hold", () => hold.promise);
    });
    const removed = defineWorkflow({ name: NAME, version: "1" }, async (ctx) => {
      await ctx.step("tax", () => 19);
      await ctx.step("hold", () => "go");
    });
    const queue = `q-${randomUUID()}`;
    const run = await startAndClaim(queue);
    const oldWorker = executeRun(run, deps(patched));
    await waitFor(async () => ((await loadSteps(db.pool, run.id)).length === 2 ? true : undefined));
    expect(await executeRun(await takeOver(run, queue), deps(removed))).toBe("failed");
    expect((await getRun(db.pool, run.id))?.error).toMatchObject({ name: "NonDeterminismError" });
    hold.resolve("late");
    await oldWorker;
  });
});
