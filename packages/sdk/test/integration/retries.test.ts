import { claimRuns, ensureTenant, getRun, loadSteps, reapExpiredLeases, startRun } from "@tenaz/core";
import { useTestDatabase, waitFor } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  defineWorkflow,
  executeRun,
  LeaseLostError,
  NonRetryableError,
  RunFailedError,
  silentLogger,
  Tenaz,
  WorkflowRegistry,
  type Workflow,
} from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 12 });

let tenaz: Tenaz;
beforeAll(() => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "retry-tests", logger: silentLogger });
});
afterAll(async () => {
  await tenaz.close();
});

function work(workflows: Workflow<never, unknown>[], extra: { longRetryDelayMs?: number } = {}): string {
  const queue = `q-${randomUUID()}`;
  void tenaz.worker({ queue, workflows, pollMs: 50, ...extra }).run();
  return queue;
}

const attemptRows = async (runId: string) =>
  (
    await db.pool.query<{ seq: number; attempt: number; failed_at: Date }>(
      "select seq, attempt, failed_at from tenaz.step_attempts where run_id = $1 order by seq, attempt",
      [runId],
    )
  ).rows;

describe("step retries", () => {
  it("retries a failing step and succeeds, passing the attempt number", async () => {
    const seen: number[] = [];
    const flaky = defineWorkflow({ name: "flaky", version: "1" }, async (ctx) =>
      ctx.step(
        "call",
        ({ attempt }) => {
          seen.push(attempt);
          if (attempt < 3) throw new Error(`attempt ${attempt} failed`);
          return "third time lucky";
        },
        { retries: 3, backoff: { initial: 20 } },
      ),
    );
    const run = await tenaz.start(flaky, null, { queue: work([flaky]) });
    expect(await run.result({ timeoutMs: 10_000 })).toBe("third time lucky");
    expect(seen).toEqual([1, 2, 3]);
    expect((await attemptRows(run.id)).map((r) => r.attempt)).toEqual([1, 2]);
    expect((await getRun(db.pool, run.id))?.claims).toBe(1);
  });

  it("fails the step and the run once the retries run out", async () => {
    const doomed = defineWorkflow({ name: "doomed", version: "1" }, async (ctx) =>
      ctx.step("call", ({ attempt }) => {
        throw new Error(`no luck ${attempt}`);
      }, { retries: 2, backoff: { initial: 10 } }),
    );
    const run = await tenaz.start(doomed, null, { queue: work([doomed]) });
    const error = await run.result({ timeoutMs: 10_000 }).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(RunFailedError);
    expect((error as RunFailedError).error).toMatchObject({ name: "StepError", message: 'Step "call" failed: no luck 3' });
    expect((await attemptRows(run.id)).map((r) => r.attempt)).toEqual([1, 2, 3]);
    expect((await loadSteps(db.pool, run.id))[0]).toMatchObject({ status: "failed", error: { message: "no luck 3" } });
  });

  it("does not retry a NonRetryableError", async () => {
    let calls = 0;
    const strict = defineWorkflow({ name: "strict", version: "1" }, async (ctx) =>
      ctx.step("validate", () => {
        calls++;
        throw new NonRetryableError("invalid document", { code: "E_422" });
      }, { retries: 5, backoff: { initial: 10 } }),
    );
    const run = await tenaz.start(strict, null, { queue: work([strict]) });
    const error = (await run.result({ timeoutMs: 10_000 }).catch((e: unknown) => e)) as RunFailedError;
    expect(calls).toBe(1);
    expect(error.error).toMatchObject({ name: "StepError", code: "E_422" });
  });

  it("waits at least half of each backoff delay between attempts", async () => {
    const slow = defineWorkflow({ name: "backoff", version: "1" }, async (ctx) =>
      ctx.step("call", ({ attempt }) => {
        if (attempt < 4) throw new Error("again");
        return "ok";
      }, { retries: 4, backoff: { initial: 100, factor: 2 } }),
    );
    const run = await tenaz.start(slow, null, { queue: work([slow]) });
    await run.result({ timeoutMs: 10_000 });
    const rows = await attemptRows(run.id);
    const gaps = rows.slice(1).map((row, i) => row.failed_at.getTime() - rows[i]!.failed_at.getTime());
    expect(gaps).toHaveLength(2);
    expect(gaps[0]).toBeGreaterThanOrEqual(50);
    expect(gaps[1]).toBeGreaterThanOrEqual(100);
  });

  it("sleeps through a long delay without holding the lease", async () => {
    const patient = defineWorkflow({ name: "patient", version: "1" }, async (ctx) =>
      ctx.step("call", ({ attempt }) => {
        if (attempt === 1) throw new Error("try later");
        return `done on ${attempt}`;
      }, { retries: 1, backoff: { initial: 800, jitter: false } }),
    );
    const run = await tenaz.start(patient, null, { queue: work([patient], { longRetryDelayMs: 300 }) });

    const sleeping = await waitFor(async () => {
      const r = await getRun(db.pool, run.id);
      return r?.status === "sleeping" ? r : undefined;
    }, { what: "the run to sleep" });
    expect(sleeping.leaseOwner).toBeNull();

    expect(await run.result({ timeoutMs: 10_000 })).toBe("done on 2");
    const after = await getRun(db.pool, run.id);
    expect(after).toMatchObject({ claims: 2, recoveries: 0 });
    const history = await db.pool.query<{ type: string }>("select type from tenaz.history where run_id = $1 order by id", [run.id]);
    expect(history.rows.map((r) => r.type)).toEqual([
      "run_created", "run_claimed", "step_attempt_failed", "run_suspended", "run_claimed", "step_completed", "run_succeeded",
    ]);
  });

  it("carries on counting attempts after another worker takes the run over", async () => {
    const tenantId = await ensureTenant(db.pool, "retry-tests");
    const attemptsSeen: number[] = [];
    const counted = defineWorkflow({ name: "counted", version: "1" }, async (ctx) =>
      ctx.step("call", ({ attempt }) => {
        attemptsSeen.push(attempt);
        if (attempt === 1) throw new Error("first fails");
        return "second works";
      }, { retries: 3, backoff: { initial: 4_000, jitter: false } }),
    );
    const queue = `q-${randomUUID()}`;
    const { id } = await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "counted", workflowVersion: "1", input: null });
    const deps = { db: db.pool, workerId: randomUUID(), registry: new WorkflowRegistry([counted]), logger: silentLogger };
    const [first] = await claimRuns(db.pool, { queue, limit: 1, workerId: deps.workerId, leaseMs: 30_000, workflows: [counted] });
    const heartbeat = new AbortController(); // what a real worker's heartbeat does when the lease is gone
    const oldWorker = executeRun(first!, deps, heartbeat.signal);
    await waitFor(async () => ((await attemptRows(id)).length === 1 ? true : undefined));

    await db.pool.query("update tenaz.runs set lease_expires_at = now() - interval '1 second' where id = $1", [id]);
    await reapExpiredLeases(db.pool);
    heartbeat.abort(new LeaseLostError(id, "heartbeat"));
    const [second] = await claimRuns(db.pool, { queue, limit: 1, workerId: randomUUID(), leaseMs: 30_000, workflows: [counted] });
    expect(await executeRun(second!, deps)).toBe("succeeded");
    expect(attemptsSeen).toEqual([1, 2]);
    expect(await oldWorker).toBe("lease_lost");
  });

  it("still waits out the backoff after a take-over, counting from the last failure", async () => {
    const tenantId = await ensureTenant(db.pool, "retry-tests");
    const startedAt: number[] = [];
    const patient = defineWorkflow({ name: "backoff-after-takeover", version: "1" }, async (ctx) =>
      ctx.step("call", ({ attempt }) => {
        startedAt.push(Date.now());
        if (attempt === 1) throw new Error("first fails");
        return "second works";
      }, { retries: 2, backoff: { initial: 1_500, jitter: false } }),
    );
    const queue = `q-${randomUUID()}`;
    const { id } = await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "backoff-after-takeover", workflowVersion: "1", input: null });
    const deps = { db: db.pool, workerId: randomUUID(), registry: new WorkflowRegistry([patient]), logger: silentLogger };
    const [first] = await claimRuns(db.pool, { queue, limit: 1, workerId: deps.workerId, leaseMs: 30_000, workflows: [patient] });
    const oldWorker = executeRun(first!, deps);
    await waitFor(async () => ((await attemptRows(id)).length === 1 ? true : undefined));

    // The worker dies during its backoff wait; another takes over at once.
    await db.pool.query("update tenaz.runs set lease_expires_at = now() - interval '1 second' where id = $1", [id]);
    await reapExpiredLeases(db.pool);
    const [second] = await claimRuns(db.pool, { queue, limit: 1, workerId: randomUUID(), leaseMs: 30_000, workflows: [patient] });
    expect(await executeRun(second!, deps)).toBe("succeeded");
    await oldWorker;

    const [failure] = await attemptRows(id);
    expect(startedAt[1]! - failure!.failed_at.getTime()).toBeGreaterThanOrEqual(1_450);
  });

  it("rejects bad retry options as a failed run", async () => {
    const bad = defineWorkflow({ name: "bad-options", version: "1" }, async (ctx) => ctx.step("call", () => 1, { retries: -2 }));
    const run = await tenaz.start(bad, null, { queue: work([bad]) });
    const error = (await run.result({ timeoutMs: 10_000 }).catch((e: unknown) => e)) as RunFailedError;
    expect(error.error).toMatchObject({ name: "TypeError" });
  });
});
