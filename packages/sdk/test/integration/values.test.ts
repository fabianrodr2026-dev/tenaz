import { claimRuns, ensureTenant, loadSteps, reapExpiredLeases, startRun } from "@tenaz/core";
import { useTestDatabase, waitFor } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { defineWorkflow, executeRun, silentLogger, Tenaz, WorkflowRegistry, type RunFailedError, type Workflow } from "../../src/index.ts";

const db = useTestDatabase();

let tenaz: Tenaz;
beforeAll(() => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "value-tests", logger: silentLogger });
});
afterAll(async () => {
  await tenaz.close();
});

function work(workflows: Workflow<never, unknown>[]): string {
  const queue = `q-${randomUUID()}`;
  void tenaz.worker({ queue, workflows, pollMs: 50 }).run();
  return queue;
}

describe("ctx.now, ctx.random and ctx.uuid", () => {
  it("return values of the right kind and save them as steps", async () => {
    const wf = defineWorkflow({ name: "values", version: "1" }, async (ctx) => {
      const now = await ctx.now();
      const random = await ctx.random();
      const id = await ctx.uuid();
      return { now, random, id };
    });
    const before = Date.now();
    const run = await tenaz.start(wf, null, { queue: work([wf]) });
    const result = await run.result({ timeoutMs: 10_000 });
    expect(result.now).toBeInstanceOf(Date);
    expect(result.now.getTime()).toBeGreaterThanOrEqual(before - 1_000);
    expect(result.random).toBeGreaterThanOrEqual(0);
    expect(result.random).toBeLessThan(1);
    expect(result.id).toMatch(/^[0-9a-f-]{36}$/);
    expect((await loadSteps(db.pool, run.id)).map((s) => s.name)).toEqual(["$now", "$random", "$uuid"]);
  });

  it("give a replay the same values as the first execution", async () => {
    const tenantId = await ensureTenant(db.pool, "value-tests");
    const seen: unknown[] = [];
    const hold = Promise.withResolvers<string>();
    let block = true;
    const wf = defineWorkflow({ name: "stable-values", version: "1" }, async (ctx) => {
      const values = [await ctx.now(), await ctx.random(), await ctx.uuid()];
      seen.push(values);
      await ctx.step("hold", () => (block ? hold.promise : "go"));
      return values;
    });
    const queue = `q-${randomUUID()}`;
    const { id } = await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "stable-values", workflowVersion: "1", input: null });
    const deps = { db: db.pool, workerId: randomUUID(), registry: new WorkflowRegistry([wf]), logger: silentLogger };
    const [first] = await claimRuns(db.pool, { queue, limit: 1, workerId: deps.workerId, leaseMs: 30_000, workflows: [wf] });
    const oldWorker = executeRun(first!, deps);
    await waitFor(() => (seen.length === 1 ? true : undefined));

    block = false;
    await db.pool.query("update tenaz.runs set lease_expires_at = now() - interval '1 second' where id = $1", [id]);
    await reapExpiredLeases(db.pool);
    const [second] = await claimRuns(db.pool, { queue, limit: 1, workerId: randomUUID(), leaseMs: 30_000, workflows: [wf] });
    expect(await executeRun(second!, deps)).toBe("succeeded");
    hold.resolve("late");
    await oldWorker;
    expect(seen[1]).toEqual(seen[0]);
  });

  it("keep names starting with $ for themselves", async () => {
    const wf = defineWorkflow({ name: "dollar-name", version: "1" }, async (ctx) => ctx.step("$mine", () => 1));
    const run = await tenaz.start(wf, null, { queue: work([wf]) });
    const error = (await run.result({ timeoutMs: 10_000 }).catch((e: unknown) => e)) as RunFailedError;
    expect(error.error).toMatchObject({ name: "TypeError", message: expect.stringContaining("$") as string });
  });
});
