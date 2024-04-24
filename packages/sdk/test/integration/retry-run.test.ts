import { claimRuns, getRun, loadSteps, retryRun } from "@tenaz/core";
import { useTestDatabase } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { defineWorkflow, RunFailedError, RunNotFoundError, silentLogger, Tenaz, type Workflow } from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 12 });

let tenaz: Tenaz;
beforeAll(() => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "retry-run-tests", logger: silentLogger });
});
afterAll(async () => {
  await tenaz.close();
});

function work(workflows: Workflow<never, unknown>[], queue = `q-${randomUUID()}`): string {
  void tenaz.worker({ queue, workflows, pollMs: 50, reaperMs: 100 }).run();
  return queue;
}

describe("retrying a failed run", () => {
  it("re-runs from the failed step, keeping what was already saved", async () => {
    const calls = { first: 0, second: 0 };
    let broken = true;
    const wf = defineWorkflow({ name: "fragile", version: "1" }, async (ctx) => {
      const a = await ctx.step("first", () => {
        calls.first++;
        return "a";
      });
      const b = await ctx.step("second", () => {
        calls.second++;
        if (broken) throw new Error("dependency down");
        return "b";
      });
      return a + b;
    });
    const run = await tenaz.start(wf, null, { queue: work([wf]) });
    await expect(run.result({ timeoutMs: 10_000 })).rejects.toBeInstanceOf(RunFailedError);

    broken = false;
    expect(await tenaz.retry(run.id)).toMatchObject({ retried: true, fromSeq: 2 });
    expect(await run.result({ timeoutMs: 10_000 })).toBe("ab");
    expect(calls).toEqual({ first: 1, second: 2 });

    const after = await getRun(db.pool, run.id);
    expect(after).toMatchObject({ status: "succeeded", error: null, recoveries: 0 });
    expect((await loadSteps(db.pool, run.id)).map((s) => `${s.name}:${s.status}`)).toEqual(["first:completed", "second:completed"]);
    const attempts = await db.pool.query("select count(*)::int as n from tenaz.step_attempts where run_id = $1", [run.id]);
    expect(attempts.rows[0]).toEqual({ n: 0 });
    const history = await db.pool.query("select data from tenaz.history where run_id = $1 and type = 'run_retried'", [run.id]);
    expect(history.rows).toEqual([{ data: { from_seq: 2 } }]);
  });

  it("restarts the replay of a run that failed without a failed step", async () => {
    const queue = `q-${randomUUID()}`;
    const wf = defineWorkflow({ name: "recovered-too-often", version: "1" }, async (ctx) => ctx.step("work", () => "done"));
    const run = await tenaz.start(wf, null, { queue });
    await claimRuns(db.pool, { queue, limit: 1, workerId: randomUUID(), leaseMs: 30_000, workflows: [wf] });
    await db.pool.query(
      `update tenaz.runs set status = 'failed', lease_owner = null, lease_expires_at = null, finished_at = now(), recoveries = 11,
         error = '{"name":"TenazError","message":"The run lost its lease too many times","code":"max_recoveries_exceeded"}'
       where id = $1`,
      [run.id],
    );
    expect(await tenaz.retry(run.id)).toMatchObject({ retried: true, fromSeq: null });
    work([wf], queue);
    expect(await run.result({ timeoutMs: 10_000 })).toBe("done");
  });

  it("does nothing for a run that has not failed, and raises RunNotFoundError for an unknown one", async () => {
    const wf = defineWorkflow({ name: "fine", version: "1" }, () => "ok");
    const run = await tenaz.start(wf, null, { queue: work([wf]) });
    await run.result({ timeoutMs: 10_000 });
    expect(await tenaz.retry(run.id)).toMatchObject({ retried: false, status: "succeeded" });
    await expect(tenaz.retry(randomUUID())).rejects.toBeInstanceOf(RunNotFoundError);
    expect(await retryRun(db.pool, { runId: "not-a-run" })).toBeNull();
  });
});
