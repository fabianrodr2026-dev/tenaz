import { claimRuns, ensureTenant, getRun, startRun, suspendWaiting } from "@tenaz/core";
import { useTestDatabase, waitFor } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { ChildFailedError} from "../../src/index.ts";
import { defineWorkflow, executeRun, silentLogger, Tenaz, WorkflowRegistry, type Workflow } from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 14 });

let tenaz: Tenaz;
beforeAll(() => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "child-tests", logger: silentLogger });
});
afterAll(async () => {
  await tenaz.close();
});

function work(workflows: Workflow<never, unknown>[], queue = `q-${randomUUID()}`): string {
  void tenaz.worker({ queue, workflows, pollMs: 50, reaperMs: 100 }).run();
  return queue;
}

const square = defineWorkflow({ name: "square", version: "1" }, async (ctx, n: number) => ctx.step("multiply", () => n * n));
const explode = defineWorkflow({ name: "explode-child", version: "1" }, async (ctx) => {
  await ctx.step("boom", () => {
    throw Object.assign(new Error("child broke"), { code: "E_CHILD" });
  });
});

const childrenOf = async (parentId: string) =>
  (await db.pool.query<{ id: string }>("select id from tenaz.runs where parent_run_id = $1", [parentId])).rows.map((r) => r.id);

describe("ctx.child", () => {
  it("starts a child run, waits for it without a lease, and returns its result", async () => {
    const childQueue = `q-${randomUUID()}`;
    const parent = defineWorkflow({ name: "parent", version: "1" }, async (ctx, n: number) => {
      const squared = await ctx.child("square", square, n, { queue: childQueue });
      return squared + 1;
    });
    const run = await tenaz.start(parent, 7, { queue: work([parent]) });

    await waitFor(async () => ((await getRun(db.pool, run.id))?.status === "waiting" ? true : undefined), { what: "the parent to wait" });
    const [childId] = await childrenOf(run.id);
    expect(await getRun(db.pool, childId!)).toMatchObject({ status: "pending", queue: childQueue, idempotencyKey: `${run.id}:1` });

    work([square], childQueue);
    expect(await run.result({ timeoutMs: 10_000 })).toBe(50);
    expect((await getRun(db.pool, run.id))?.claims).toBe(2);
  });

  it("raises ChildFailedError in the parent, which can catch it, and the same on replay", async () => {
    const parent = defineWorkflow({ name: "careful-parent", version: "1" }, async (ctx) => {
      try {
        await ctx.child("risky", explode, null);
        return "no error?";
      } catch (error) {
        const failed = error as ChildFailedError;
        return `${failed.name}: ${failed.failure.message} (${failed.code ?? "no code"})`;
      }
    });
    const queue = `q-${randomUUID()}`;
    const run = await tenaz.start(parent, null, { queue: work([parent, explode], queue) });
    expect(await run.result({ timeoutMs: 10_000 })).toBe('ChildFailedError: Step "boom" failed: child broke (E_CHILD)');
  });

  it("runs children in parallel and never starts a child twice on replay", async () => {
    const tenantId = await ensureTenant(db.pool, "child-tests");
    const fanOut = defineWorkflow({ name: "fan-out", version: "1" }, async (ctx) =>
      Promise.all([1, 2, 3].map((n) => ctx.child(`square-${n}`, square, n))),
    );
    const queue = `q-${randomUUID()}`;
    const { id } = await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "fan-out", workflowVersion: "1", input: null });
    const deps = { db: db.pool, workerId: randomUUID(), registry: new WorkflowRegistry([fanOut]), logger: silentLogger };

    // First execution starts the three children and suspends; nobody works the children yet.
    const [first] = await claimRuns(db.pool, { queue, limit: 1, workerId: deps.workerId, leaseMs: 30_000, workflows: [fanOut] });
    expect(await executeRun(first!, deps)).toBe("suspended");
    expect(await childrenOf(id)).toHaveLength(3);

    // Woken early, the replay finds the same children instead of starting new ones.
    await db.pool.query("update tenaz.runs set status = 'pending', available_at = now() where id = $1", [id]);
    const [second] = await claimRuns(db.pool, { queue, limit: 1, workerId: deps.workerId, leaseMs: 30_000, workflows: [fanOut] });
    expect(await executeRun(second!, deps)).toBe("suspended");
    expect(await childrenOf(id)).toHaveLength(3);

    work([fanOut, square], queue);
    expect(await tenaz.result(id, { timeoutMs: 10_000 })).toEqual([1, 4, 9]);
  });

  it("does not suspend when a child finished while the parent waited for its own lock", async () => {
    const tenantId = await ensureTenant(db.pool, "child-tests");
    const parent = defineWorkflow({ name: "racing-parent", version: "1" }, async (ctx) => ctx.child("kid", square, 3));
    const queue = `q-${randomUUID()}`;
    const { id } = await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "racing-parent", workflowVersion: "1", input: null });
    const deps = { db: db.pool, workerId: randomUUID(), registry: new WorkflowRegistry([parent]), logger: silentLogger };
    const [first] = await claimRuns(db.pool, { queue, limit: 1, workerId: deps.workerId, leaseMs: 30_000, workflows: [parent] });
    expect(await executeRun(first!, deps)).toBe("suspended");
    const [childId] = await childrenOf(id);

    await db.pool.query("update tenaz.runs set status = 'pending', available_at = now() where id = $1", [id]);
    const [again] = await claimRuns(db.pool, { queue, limit: 1, workerId: deps.workerId, leaseMs: 30_000, workflows: [parent] });
    const lease = { runId: id, fencingToken: again!.fencingToken };

    const holder = await db.pool.connect();
    try {
      await holder.query("begin");
      await holder.query("select 1 from tenaz.runs where id = $1 for update", [id]);
      const suspending = suspendWaiting(db.pool, { ...lease, status: "waiting", wakeAt: null, signalNames: [], childKeys: [`${id}:1`], reason: "child" });
      await new Promise((resolve) => setTimeout(resolve, 200));
      await holder.query("update tenaz.runs set status = 'succeeded', output = '9', finished_at = now() where id = $1", [childId]);
      await holder.query("commit");
      expect(await suspending).toBe("retry");
    } finally {
      holder.release();
    }
  });
});

describe("ctx.start", () => {
  it("starts a run without waiting and returns the same id on replay", async () => {
    const queue = `q-${randomUUID()}`;
    const ids: string[] = [];
    const launcher = defineWorkflow({ name: "launcher", version: "1" }, async (ctx) => {
      const childId = await ctx.start("launch", square, 5);
      ids.push(childId);
      await ctx.sleep("pause", "150ms");
      return childId;
    });
    const run = await tenaz.start(launcher, null, { queue: work([launcher, square], queue) });
    const childId = await run.result({ timeoutMs: 10_000 });
    expect(ids).toEqual([childId, childId]);
    expect(await tenaz.result(childId, { timeoutMs: 10_000 })).toBe(25);
    expect((await getRun(db.pool, childId))?.parentRunId).toBeNull();
  });
});
