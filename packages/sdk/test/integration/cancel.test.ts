import { claimRuns, ensureTenant, getRun, loadSteps, reapExpiredLeases, requestCancel, startRun } from "@tenaz/core";
import { useTestDatabase, waitFor } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  CancelledError,
  defineWorkflow,
  executeRun,
  RunFailedError,
  RunNotFoundError,
  silentLogger,
  Tenaz,
  WorkflowRegistry,
  type Workflow,
} from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 14 });

let tenaz: Tenaz;
beforeAll(() => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "cancel-tests", logger: silentLogger });
});
afterAll(async () => {
  await tenaz.close();
});

function work(workflows: Workflow<never, unknown>[], queue = `q-${randomUUID()}`): string {
  void tenaz.worker({ queue, workflows, pollMs: 50, heartbeatMs: 100, leaseMs: 1_000, reaperMs: 100 }).run();
  return queue;
}

const statusIs = (id: string, status: string) =>
  waitFor(async () => ((await getRun(db.pool, id))?.status === status ? true : undefined), { what: `run ${id} to be ${status}` });

async function expectCancelled(id: string): Promise<void> {
  const error = await tenaz.result(id, { timeoutMs: 10_000 }).catch((e: unknown) => e);
  expect(error).toBeInstanceOf(RunFailedError);
  expect(error).toMatchObject({ status: "cancelled", error: { name: "CancelledError" } });
}

describe("cancellation", () => {
  it("wakes a sleeping run and ends it as cancelled", async () => {
    const napper = defineWorkflow({ name: "napper", version: "1" }, async (ctx) => {
      await ctx.sleep("long", "1h");
      return "woke up";
    });
    const run = await tenaz.start(napper, null, { queue: work([napper]) });
    await statusIs(run.id, "sleeping");

    expect(await tenaz.cancel(run.id, { reason: "customer left" })).toMatchObject({ requested: true });
    await expectCancelled(run.id);
    const history = await db.pool.query("select data from tenaz.history where run_id = $1 and type = 'cancel_requested'", [run.id]);
    expect(history.rows).toEqual([{ data: { reason: "customer left" } }]);
  });

  it("lets the current step finish and stops before the next one", async () => {
    const started = Promise.withResolvers<void>();
    const finish = Promise.withResolvers<string>();
    let secondRan = false;
    const twoSteps = defineWorkflow({ name: "two-steps", version: "1" }, async (ctx) => {
      await ctx.step("first", () => {
        started.resolve();
        return finish.promise;
      });
      await ctx.step("second", () => {
        secondRan = true;
      });
    });
    const run = await tenaz.start(twoSteps, null, { queue: work([twoSteps]) });
    await started.promise;
    await tenaz.cancel(run.id);
    await waitFor(async () => ((await getRun(db.pool, run.id))?.cancelRequested ? true : undefined));
    await new Promise((resolve) => setTimeout(resolve, 300)); // a heartbeat brings the request to the worker
    finish.resolve("done");

    await expectCancelled(run.id);
    expect(secondRan).toBe(false);
    expect((await loadSteps(db.pool, run.id)).map((s) => [s.name, s.status])).toEqual([
      ["first", "completed"],
      ["$cancel", "failed"],
    ]);
  });

  it("lets the workflow clean up after the cancellation, and still ends cancelled", async () => {
    const tidy = defineWorkflow({ name: "tidy", version: "1" }, async (ctx) => {
      try {
        await ctx.waitForEvent("never-comes");
        return "finished";
      } catch (error) {
        if (!(error instanceof CancelledError)) throw error;
        await ctx.step("release-hold", () => "released");
        return "cleaned up";
      }
    });
    const run = await tenaz.start(tidy, null, { queue: work([tidy]) });
    await statusIs(run.id, "waiting");
    await tenaz.cancel(run.id);
    await expectCancelled(run.id);
    const steps = await loadSteps(db.pool, run.id);
    expect(steps.map((s) => [s.name, s.kind, s.status])).toEqual([
      ["never-comes", "wait", "failed"],
      ["release-hold", "step", "completed"],
    ]);
  });

  it("throws the cancellation at the same point when the run is replayed", async () => {
    const tenantId = await ensureTenant(db.pool, "cancel-tests");
    const cleanupCalls: number[] = [];
    const hold = Promise.withResolvers<string>();
    let holdCleanup = true;
    const replayed = defineWorkflow({ name: "replayed-cancel", version: "1" }, async (ctx) => {
      try {
        await ctx.step("a", () => "a");
        await ctx.step("b", () => "b");
      } catch (error) {
        if (!(error instanceof CancelledError)) throw error;
        await ctx.step("cleanup", () => {
          cleanupCalls.push(Date.now());
          return holdCleanup ? hold.promise : "clean";
        });
      }
      return "x";
    });
    const queue = `q-${randomUUID()}`;
    const { id } = await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "replayed-cancel", workflowVersion: "1", input: null });
    await requestCancel(db.pool, { runId: id });
    const deps = { db: db.pool, workerId: randomUUID(), registry: new WorkflowRegistry([replayed]), logger: silentLogger };

    // Cancellation was requested before the run started, so it lands at the very first step.
    const [first] = await claimRuns(db.pool, { queue, limit: 1, workerId: deps.workerId, leaseMs: 30_000, workflows: [replayed] });
    expect(first?.cancelRequested).toBe(true);
    const oldWorker = executeRun(first!, deps);
    await waitFor(() => (cleanupCalls.length === 1 ? true : undefined));

    holdCleanup = false;
    await db.pool.query("update tenaz.runs set lease_expires_at = now() - interval '1 second' where id = $1", [id]);
    await reapExpiredLeases(db.pool);
    const [second] = await claimRuns(db.pool, { queue, limit: 1, workerId: randomUUID(), leaseMs: 30_000, workflows: [replayed] });
    expect(await executeRun(second!, deps)).toBe("cancelled");
    hold.resolve("late");
    await oldWorker;

    expect((await loadSteps(db.pool, id)).map((s) => s.name)).toEqual(["$cancel", "cleanup"]);
    expect((await getRun(db.pool, id))?.status).toBe("cancelled");
  });

  it("cancels the children a parent is waiting for", async () => {
    const queue = `q-${randomUUID()}`;
    const slowChild = defineWorkflow({ name: "slow-child", version: "1" }, async (ctx) => {
      await ctx.sleep("forever", "1d");
    });
    const parent = defineWorkflow({ name: "cancel-parent", version: "1" }, async (ctx) => ctx.child("kid", slowChild, null));
    const run = await tenaz.start(parent, null, { queue: work([parent, slowChild], queue) });
    await statusIs(run.id, "waiting");
    const childId = (await db.pool.query<{ id: string }>("select id from tenaz.runs where parent_run_id = $1", [run.id])).rows[0]!.id;
    await statusIs(childId, "sleeping");

    await tenaz.cancel(run.id);
    await expectCancelled(run.id);
    await expectCancelled(childId);
  });

  it("does nothing for a finished run and raises RunNotFoundError for an unknown one", async () => {
    const quick = defineWorkflow({ name: "quick-done", version: "1" }, () => "done");
    const run = await tenaz.start(quick, null, { queue: work([quick]) });
    await run.result({ timeoutMs: 10_000 });
    expect(await tenaz.cancel(run.id)).toMatchObject({ requested: false, status: "succeeded" });
    await expect(tenaz.cancel(randomUUID())).rejects.toBeInstanceOf(RunNotFoundError);
  });
});
