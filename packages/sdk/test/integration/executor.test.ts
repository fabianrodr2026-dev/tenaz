import { claimRuns, ensureTenant, getRun, loadSteps, reapExpiredLeases, startRun, type ClaimedRun } from "@tenaz/core";
import { useTestDatabase } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import pg from "pg";
import { beforeAll, describe, expect, it } from "vitest";
import {
  defineWorkflow,
  executeRun,
  LeaseLostError,
  silentLogger,
  StepError,
  WorkerStoppingError,
  WorkflowRegistry,
  type StepInfo,
  type Workflow,
} from "../../src/index.ts";

const db = useTestDatabase();
const workerId = randomUUID();

let tenantId: string;
beforeAll(async () => {
  tenantId = await ensureTenant(db.pool, "executor-tests");
});

interface Started {
  readonly claimed: ClaimedRun;
  readonly queue: string;
}

async function startAndClaim(workflow: Workflow<never, unknown>, input: unknown): Promise<Started> {
  const queue = `q-${randomUUID()}`;
  await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: workflow.name, workflowVersion: workflow.version, input });
  const [claimed] = await claimRuns(db.pool, { queue, limit: 1, workerId, leaseMs: 30_000, workflows: [workflow] });
  return { claimed: claimed!, queue };
}

/** What the reaper and another worker do when the first worker stops heartbeating. */
async function takeOver(started: Started, workflow: Workflow<never, unknown>): Promise<ClaimedRun> {
  await db.pool.query("update tenaz.runs set lease_expires_at = now() - interval '1 second' where id = $1", [started.claimed.id]);
  await reapExpiredLeases(db.pool);
  const [claimed] = await claimRuns(db.pool, { queue: started.queue, limit: 1, workerId: randomUUID(), leaseMs: 30_000, workflows: [workflow] });
  if (!claimed) throw new Error("take-over claim found nothing");
  return claimed;
}

const run = (claimed: ClaimedRun, workflows: Workflow<never, unknown>[], options: { signal?: AbortSignal; pool?: pg.Pool } = {}) =>
  executeRun(claimed, { db: options.pool ?? db.pool, workerId, registry: new WorkflowRegistry(workflows), logger: silentLogger }, options.signal);

describe("executeRun", () => {
  it("runs the steps in order and saves the result", async () => {
    const seen: StepInfo[] = [];
    const wf = defineWorkflow({ name: "linear", version: "1" }, async (ctx, input: { n: number }) => {
      const a = await ctx.step("double", (info) => {
        seen.push(info);
        return input.n * 2;
      });
      const b = await ctx.step("add", () => a + 1);
      return { result: await ctx.step("format", () => `n=${b}`) };
    });
    const { claimed } = await startAndClaim(wf, { n: 20 });

    expect(await run(claimed, [wf])).toBe("succeeded");
    expect(await getRun(db.pool, claimed.id)).toMatchObject({ status: "succeeded", output: { result: "n=41" } });
    expect((await loadSteps(db.pool, claimed.id)).map((s) => [s.seq, s.name, s.status])).toEqual([
      [1, "double", "completed"],
      [2, "add", "completed"],
      [3, "format", "completed"],
    ]);
    expect(seen[0]).toMatchObject({ idempotencyKey: `${claimed.id}:1`, attempt: 1 });
    expect(seen[0]?.signal).toBeInstanceOf(AbortSignal);
  });

  it("replays saved steps after a take-over, and fences the old worker", async () => {
    const calls = { first: 0, second: 0 };
    const stuck = Promise.withResolvers<string>();
    let blockSecond = true;
    const wf = defineWorkflow({ name: "replay", version: "1" }, async (ctx) => {
      const a = await ctx.step("first", () => {
        calls.first++;
        return "A";
      });
      const b = await ctx.step("second", () => {
        calls.second++;
        return blockSecond ? stuck.promise : "B-new";
      });
      return a + b;
    });

    const started = await startAndClaim(wf, null);
    const oldWorker = run(started.claimed, [wf]);
    await expect.poll(() => calls.second).toBe(1);

    blockSecond = false;
    const newClaim = await takeOver(started, wf);
    expect(newClaim.fencingToken).toBe(2n);
    expect(await run(newClaim, [wf])).toBe("succeeded");
    expect(calls).toEqual({ first: 1, second: 2 });

    stuck.resolve("B-old");
    expect(await oldWorker).toBe("lease_lost");

    const after = await getRun(db.pool, started.claimed.id);
    expect(after).toMatchObject({ status: "succeeded", output: "AB-new", claims: 2, recoveries: 1 });
    expect(await loadSteps(db.pool, started.claimed.id)).toHaveLength(2);
    const lost = await db.pool.query("select fencing_token from tenaz.history where run_id = $1 and type = 'lease_lost'", [started.claimed.id]);
    expect(lost.rows).toEqual([{ fencing_token: "1" }]);
  });

  it("fails the run when a step throws and nothing catches it", async () => {
    const wf = defineWorkflow({ name: "failing", version: "1" }, async (ctx) => {
      await ctx.step("charge", () => {
        throw Object.assign(new Error("card declined"), { code: "E_CARD" });
      });
      return "unreachable";
    });
    const { claimed } = await startAndClaim(wf, null);

    expect(await run(claimed, [wf])).toBe("failed");
    const after = await getRun(db.pool, claimed.id);
    expect(after?.status).toBe("failed");
    expect(after?.error).toMatchObject({ name: "StepError", message: 'Step "charge" failed: card declined', code: "E_CARD" });
    const [step] = await loadSteps(db.pool, claimed.id);
    expect(step).toMatchObject({ name: "charge", status: "failed", error: { name: "Error", message: "card declined", code: "E_CARD" } });
    const attempts = await db.pool.query("select attempt from tenaz.step_attempts where run_id = $1", [claimed.id]);
    expect(attempts.rows).toEqual([{ attempt: 1 }]);
  });

  it("lets the workflow catch a failed step, and rethrows the same error on replay", async () => {
    const caught: StepError[] = [];
    const stuck = Promise.withResolvers<string>();
    let block = true;
    const wf = defineWorkflow({ name: "catching", version: "1" }, async (ctx) => {
      let plan = "card";
      try {
        await ctx.step("charge-card", () => {
          throw new RangeError("limit reached");
        });
      } catch (error) {
        caught.push(error as StepError);
        plan = "invoice";
      }
      return ctx.step("send", () => (block ? stuck.promise : plan));
    });

    const started = await startAndClaim(wf, null);
    const oldWorker = run(started.claimed, [wf]);
    await expect.poll(() => caught.length).toBe(1);
    block = false;
    expect(await run(await takeOver(started, wf), [wf])).toBe("succeeded");
    stuck.resolve("late");
    await oldWorker;

    expect(caught).toHaveLength(2);
    expect(caught[0]).toBeInstanceOf(StepError);
    expect(caught[1]).toBeInstanceOf(StepError);
    expect({ ...caught[1], stack: undefined }).toEqual({ ...caught[0], stack: undefined });
    expect(caught[1]?.failure).toMatchObject({ name: "RangeError", message: "limit reached" });
    expect((await getRun(db.pool, started.claimed.id))?.output).toBe("invoice");
    const attempts = await db.pool.query("select count(*)::int as n from tenaz.step_attempts where run_id = $1", [started.claimed.id]);
    expect(attempts.rows[0]).toEqual({ n: 1 });
  });

  it("fails the run, and does not retry it, when replay takes a different path", async () => {
    let path = "a";
    const stuck = Promise.withResolvers<void>();
    const wf = defineWorkflow({ name: "changing", version: "1" }, async (ctx) => {
      await ctx.step(path, () => path);
      try {
        await ctx.step("wait", () => stuck.promise);
      } catch {
        // swallowing errors must not hide non-determinism
      }
      return "done";
    });
    const started = await startAndClaim(wf, null);
    const oldWorker = run(started.claimed, [wf]);
    await expect.poll(async () => (await loadSteps(db.pool, started.claimed.id)).length).toBe(1);

    path = "b";
    expect(await run(await takeOver(started, wf), [wf])).toBe("failed");
    const after = await getRun(db.pool, started.claimed.id);
    expect(after?.error).toMatchObject({ name: "NonDeterminismError", code: "non_determinism" });
    expect(after?.error?.message).toContain('expected step "a"');
    stuck.resolve();
    await oldWorker;
  });

  it("keeps failing on non-determinism even when the workflow catches the error", async () => {
    let name = "one";
    const stuck = Promise.withResolvers<void>();
    const wf = defineWorkflow({ name: "swallowing", version: "1" }, async (ctx) => {
      try {
        await ctx.step(name, () => 1);
      } catch {
        return "pretend all is well";
      }
      await ctx.step("hold", () => stuck.promise);
      return "done";
    });
    const started = await startAndClaim(wf, null);
    const oldWorker = run(started.claimed, [wf]);
    await expect.poll(async () => (await loadSteps(db.pool, started.claimed.id)).length).toBe(1);
    name = "two";
    expect(await run(await takeOver(started, wf), [wf])).toBe("failed");
    stuck.resolve();
    await oldWorker;
  });

  it("fails the run when its result cannot be stored", async () => {
    const wf = defineWorkflow({ name: "unstorable", version: "1" }, () => new Map([[1, 2]]));
    const { claimed } = await startAndClaim(wf, null);
    expect(await run(claimed, [wf])).toBe("failed");
    expect((await getRun(db.pool, claimed.id))?.error).toMatchObject({ name: "SerializationError" });
  });

  it("fails a step whose result cannot be stored", async () => {
    const wf = defineWorkflow({ name: "unstorable-step", version: "1" }, async (ctx) => ctx.step("fn", () => () => 1));
    const { claimed } = await startAndClaim(wf, null);
    expect(await run(claimed, [wf])).toBe("failed");
    const [step] = await loadSteps(db.pool, claimed.id);
    expect(step).toMatchObject({ status: "failed", error: { name: "SerializationError" } });
  });

  it("fails the run when its stored input cannot be decoded", async () => {
    const wf = defineWorkflow({ name: "bad-input", version: "1" }, () => "never");
    const { claimed } = await startAndClaim(wf, null);
    expect(await run({ ...claimed, encodedInput: { $tz: "from-the-future" } }, [wf])).toBe("failed");
    expect((await getRun(db.pool, claimed.id))?.error).toMatchObject({ name: "SerializationError" });
  });

  it("stops at once and writes nothing when the worker says the lease is lost", async () => {
    const controller = new AbortController();
    let sawAbort = false;
    const wf = defineWorkflow({ name: "aborted", version: "1" }, async (ctx) =>
      ctx.step("slow", ({ signal }) =>
        new Promise((resolve) => {
          signal.addEventListener("abort", () => {
            sawAbort = true;
            resolve("finished anyway");
          });
        }),
      ),
    );
    const { claimed } = await startAndClaim(wf, null);
    const outcome = run(claimed, [wf], { signal: controller.signal });
    await new Promise((resolve) => setTimeout(resolve, 50));
    controller.abort(new LeaseLostError(claimed.id, "heartbeat"));

    expect(await outcome).toBe("lease_lost");
    expect(sawAbort).toBe(true);
    expect(await loadSteps(db.pool, claimed.id)).toEqual([]);
    expect((await getRun(db.pool, claimed.id))?.status).toBe("running");
  });

  it("reports stopped when the worker is shutting down", async () => {
    const controller = new AbortController();
    const wf = defineWorkflow({ name: "stopping", version: "1" }, async (ctx) =>
      ctx.step("wait", ({ signal }) => new Promise((resolve) => signal.addEventListener("abort", resolve))),
    );
    const { claimed } = await startAndClaim(wf, null);
    const outcome = run(claimed, [wf], { signal: controller.signal });
    await new Promise((resolve) => setTimeout(resolve, 50));
    controller.abort(new WorkerStoppingError());
    expect(await outcome).toBe("stopped");
  });

  it("abandons the run, without failing it, when the database goes away", async () => {
    const pool = new pg.Pool({ connectionString: db.url, max: 2 });
    const wf = defineWorkflow({ name: "db-gone", version: "1" }, async (ctx) =>
      ctx.step("cut", async () => {
        await pool.end();
        return 1;
      }),
    );
    const { claimed } = await startAndClaim(wf, null);
    expect(await run(claimed, [wf], { pool })).toBe("abandoned");
    expect((await getRun(db.pool, claimed.id))?.status).toBe("running");
  });

  it("numbers parallel steps in call order, the same way on every replay", async () => {
    const wf = defineWorkflow({ name: "parallel", version: "1" }, async (ctx) => {
      const delays = [30, 5, 15];
      return Promise.all(
        delays.map((ms, i) => ctx.step(`branch-${i}`, () => new Promise<number>((r) => setTimeout(() => r(i), ms)))),
      );
    });
    const { claimed } = await startAndClaim(wf, null);
    expect(await run(claimed, [wf])).toBe("succeeded");
    expect((await loadSteps(db.pool, claimed.id)).map((s) => `${s.seq}:${s.name}`)).toEqual(["1:branch-0", "2:branch-1", "3:branch-2"]);
    expect((await getRun(db.pool, claimed.id))?.output).toEqual([0, 1, 2]);
  });

  it("fails the run when a step has no name", async () => {
    const wf = defineWorkflow({ name: "nameless", version: "1" }, async (ctx) => ctx.step("", () => 1));
    const { claimed } = await startAndClaim(wf, null);
    expect(await run(claimed, [wf])).toBe("failed");
    expect((await getRun(db.pool, claimed.id))?.error).toMatchObject({ name: "TypeError" });
  });
});
