import { claimRuns, ensureTenant, getRun, loadSteps, reapExpiredLeases, startRun } from "@tenaz/core";
import { useTestDatabase, waitFor } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type {
  RunFailedError} from "../../src/index.ts";
import {
  CancelledError,
  CompensationError,
  defineWorkflow,
  executeRun,
  silentLogger,
  Tenaz,
  WorkflowRegistry,
  type Workflow,
} from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 12 });

let tenaz: Tenaz;
beforeAll(() => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "saga-tests", logger: silentLogger });
});
afterAll(async () => {
  await tenaz.close();
});

function work(workflows: Workflow<never, unknown>[]): string {
  const queue = `q-${randomUUID()}`;
  void tenaz.worker({ queue, workflows, pollMs: 50, heartbeatMs: 100, leaseMs: 1_000, reaperMs: 100 }).run();
  return queue;
}

const stepNames = async (runId: string) => (await loadSteps(db.pool, runId)).map((s) => `${s.name}:${s.status}`);

function trip(options: { failAt?: "charge"; failCancelFlight?: boolean } = {}) {
  return defineWorkflow({ name: `trip-${randomUUID()}`, version: "1" }, async (ctx) =>
    ctx.saga(async (saga) => {
      const hotel = await ctx.step("book-hotel", () => "H1");
      saga.add("cancel-hotel", () => `cancelled ${hotel}`);
      const flight = await ctx.step("book-flight", () => "F1");
      saga.add("cancel-flight", () => {
        if (options.failCancelFlight) throw new Error("airline is down");
        return `cancelled ${flight}`;
      });
      await ctx.step("charge", () => {
        if (options.failAt === "charge") throw new Error("card declined");
        return "paid";
      });
      return { hotel, flight };
    }),
  );
}

describe("ctx.saga", () => {
  it("does nothing extra when every step succeeds", async () => {
    const wf = trip();
    const run = await tenaz.start(wf, null, { queue: work([wf]) });
    expect(await run.result({ timeoutMs: 10_000 })).toEqual({ hotel: "H1", flight: "F1" });
    expect(await stepNames(run.id)).toEqual(["book-hotel:completed", "book-flight:completed", "charge:completed"]);
  });

  it("undoes the completed steps in reverse order, then fails with the original error", async () => {
    const wf = trip({ failAt: "charge" });
    const run = await tenaz.start(wf, null, { queue: work([wf]) });
    const error = (await run.result({ timeoutMs: 10_000 }).catch((e: unknown) => e)) as RunFailedError;
    expect(error.error).toMatchObject({ name: "StepError", message: 'Step "charge" failed: card declined' });
    expect(await stepNames(run.id)).toEqual([
      "book-hotel:completed",
      "book-flight:completed",
      "charge:failed",
      "cancel-flight:completed",
      "cancel-hotel:completed",
    ]);
  });

  it("keeps undoing when one undo fails, and reports both errors", async () => {
    const wf = trip({ failAt: "charge", failCancelFlight: true });
    const run = await tenaz.start(wf, null, { queue: work([wf]) });
    const error = (await run.result({ timeoutMs: 10_000 }).catch((e: unknown) => e)) as RunFailedError;
    expect(error.error).toMatchObject({ name: "CompensationError" });
    expect(error.error.message).toContain("card declined");
    expect(error.error.message).toContain("airline is down");
    expect(await stepNames(run.id)).toContain("cancel-hotel:completed");
  });

  it("undoes the work when the run is cancelled, and ends cancelled", async () => {
    const wf = defineWorkflow({ name: "cancelled-trip", version: "1" }, async (ctx) =>
      ctx.saga(async (saga) => {
        await ctx.step("hold-seat", () => "seat 4A");
        saga.add("release-seat", () => "released");
        await ctx.sleep("wait-for-payment", "1h");
        return "booked";
      }),
    );
    const run = await tenaz.start(wf, null, { queue: work([wf]) });
    await waitFor(async () => ((await getRun(db.pool, run.id))?.status === "sleeping" ? true : undefined));
    await tenaz.cancel(run.id);
    const error = (await run.result({ timeoutMs: 10_000 }).catch((e: unknown) => e)) as RunFailedError;
    expect(error.status).toBe("cancelled");
    expect(await stepNames(run.id)).toEqual(["hold-seat:completed", "wait-for-payment:failed", "release-seat:completed"]);
  });

  it("does not undo anything when the run only suspends", async () => {
    let undone = 0;
    const wf = defineWorkflow({ name: "suspending-saga", version: "1" }, async (ctx) =>
      ctx.saga(async (saga) => {
        await ctx.step("do", () => 1);
        saga.add("undo", () => {
          undone++;
        });
        await ctx.sleep("nap", "200ms");
        return "done";
      }),
    );
    const run = await tenaz.start(wf, null, { queue: work([wf]) });
    expect(await run.result({ timeoutMs: 10_000 })).toBe("done");
    expect(undone).toBe(0);
  });

  it("finishes the remaining undos once after a take-over in the middle of compensating", async () => {
    const tenantId = await ensureTenant(db.pool, "saga-tests");
    const calls: string[] = [];
    const hold = Promise.withResolvers<string>();
    let holdSecond = true;
    const wf = defineWorkflow({ name: "takeover-saga", version: "1" }, async (ctx) =>
      ctx.saga(async (saga) => {
        await ctx.step("a", () => "a");
        saga.add("undo-a", () => {
          calls.push("undo-a");
          return "ok";
        });
        await ctx.step("b", () => "b");
        saga.add("undo-b", () => {
          calls.push("undo-b");
          return holdSecond ? hold.promise : "ok";
        });
        await ctx.step("c", () => {
          throw new CancelledError("stop here");
        });
      }),
    );
    const queue = `q-${randomUUID()}`;
    const { id } = await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "takeover-saga", workflowVersion: "1", input: null });
    const deps = { db: db.pool, workerId: randomUUID(), registry: new WorkflowRegistry([wf]), logger: silentLogger };
    const [first] = await claimRuns(db.pool, { queue, limit: 1, workerId: deps.workerId, leaseMs: 30_000, workflows: [wf] });
    const oldWorker = executeRun(first!, deps);
    await waitFor(() => (calls.includes("undo-b") ? true : undefined));

    holdSecond = false;
    await db.pool.query("update tenaz.runs set lease_expires_at = now() - interval '1 second' where id = $1", [id]);
    await reapExpiredLeases(db.pool);
    const [second] = await claimRuns(db.pool, { queue, limit: 1, workerId: randomUUID(), leaseMs: 30_000, workflows: [wf] });
    expect(await executeRun(second!, deps)).toBe("failed");
    hold.resolve("late");
    await oldWorker;

    expect(calls).toEqual(["undo-b", "undo-b", "undo-a"]);
    expect(await stepNames(id)).toEqual(["a:completed", "b:completed", "c:failed", "undo-b:completed", "undo-a:completed"]);
  });

  it("rejects an undo without a name", async () => {
    const wf = defineWorkflow({ name: "nameless-undo", version: "1" }, async (ctx) =>
      ctx.saga((saga) => {
        saga.add("", () => 1);
        return Promise.resolve("never");
      }),
    );
    const run = await tenaz.start(wf, null, { queue: work([wf]) });
    const error = (await run.result({ timeoutMs: 10_000 }).catch((e: unknown) => e)) as RunFailedError;
    expect(error.error).toMatchObject({ name: "TypeError" });
  });
});

describe("CompensationError", () => {
  it("keeps the original error and every undo failure", () => {
    const error = new CompensationError({ name: "StepError", message: "first" }, [{ name: "StepError", message: "undo broke" }]);
    expect(error.original.message).toBe("first");
    expect(error.failures).toHaveLength(1);
    expect(error.message).toBe("first; then 1 undo failed: undo broke");
  });
});
