import { useTestDatabase } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { beforeAll, describe, expect, it } from "vitest";
import {
  checkpoint,
  claimRuns,
  decode,
  ensureTenant,
  loadSteps,
  recordAttempt,
  startRun,
  type ClaimedRun,
} from "../../src/index.ts";

const db = useTestDatabase();

let tenantId: string;
beforeAll(async () => {
  tenantId = await ensureTenant(db.pool, "checkpoint-tests");
});

const workerId = randomUUID();

/** Starts a run on its own queue and claims it, so every test has a fresh lease. */
async function claimedRun(): Promise<ClaimedRun> {
  const queue = `q-${randomUUID()}`;
  await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "wf", workflowVersion: "1", input: null });
  const [run] = await claimRuns(db.pool, { queue, limit: 1, workerId, leaseMs: 30_000, workflows: [{ name: "wf", version: "1" }] });
  return run!;
}

async function reclaim(run: ClaimedRun): Promise<bigint> {
  const { rows } = await db.pool.query<{ fencing_token: string }>(
    "update tenaz.runs set fencing_token = fencing_token + 1, claims = claims + 1 where id = $1 returning fencing_token",
    [run.id],
  );
  return BigInt(rows[0]!.fencing_token);
}

const completed = (run: ClaimedRun, seq: number, output: unknown, token = run.fencingToken) =>
  checkpoint(db.pool, { runId: run.id, fencingToken: token, seq, name: `step-${seq}`, kind: "step", status: "completed", output, workerId });

describe("checkpoint", () => {
  it("saves a completed step for the lease holder and logs it", async () => {
    const run = await claimedRun();
    const written = await completed(run, 1, { total: 10n });
    expect(written).not.toBeNull();
    expect(decode(written?.encodedOutput)).toEqual({ total: 10n });

    const steps = await loadSteps(db.pool, run.id);
    expect(steps).toHaveLength(1);
    expect(steps[0]).toMatchObject({ seq: 1, name: "step-1", kind: "step", status: "completed", error: null, wakeAt: null });
    expect(decode(steps[0]?.encodedOutput)).toEqual({ total: 10n });

    const history = await db.pool.query(
      "select type, seq, fencing_token, worker_id, data from tenaz.history where run_id = $1 and type like 'step%'",
      [run.id],
    );
    expect(history.rows).toEqual([
      { type: "step_completed", seq: 1, fencing_token: "1", worker_id: workerId, data: { name: "step-1", kind: "step" } },
    ]);
  });

  it("returns the output as stored, so the first run and a replay see the same object", async () => {
    const run = await claimedRun();
    const written = await completed(run, 1, { zebra: 1, ab: 2, a: 3 });
    const [saved] = await loadSteps(db.pool, run.id);
    expect(Object.keys(decode(written?.encodedOutput) as object)).toEqual(Object.keys(decode(saved?.encodedOutput) as object));
  });

  it("writes a checkpoint at most once", async () => {
    const run = await claimedRun();
    expect(await completed(run, 1, "first")).not.toBeNull();
    expect(await completed(run, 1, "second")).toBeNull();
    const [saved] = await loadSteps(db.pool, run.id);
    expect(decode(saved?.encodedOutput)).toBe("first");
  });

  it("rejects a worker whose lease was taken over", async () => {
    const run = await claimedRun();
    const newToken = await reclaim(run);
    expect(await completed(run, 1, "stale")).toBeNull();
    expect(await loadSteps(db.pool, run.id)).toEqual([]);
    expect(await completed(run, 1, "fresh", newToken)).not.toBeNull();
  });

  it("rejects writes for a run that is no longer running", async () => {
    const run = await claimedRun();
    await db.pool.query("update tenaz.runs set status = 'pending', lease_owner = null where id = $1", [run.id]);
    expect(await completed(run, 1, "late")).toBeNull();
  });

  it("waits for a claim in progress, then rejects the old token", async () => {
    const run = await claimedRun();
    const claimer = await db.pool.connect();
    try {
      await claimer.query("begin");
      await claimer.query("update tenaz.runs set fencing_token = fencing_token + 1 where id = $1", [run.id]);

      let settled = false;
      const pending = completed(run, 1, "racing").finally(() => {
        settled = true;
      });
      await new Promise((resolve) => setTimeout(resolve, 200));
      expect(settled).toBe(false);

      await claimer.query("commit");
      expect(await pending).toBeNull();
    } finally {
      claimer.release();
    }
  });

  it("saves a failed step with its error", async () => {
    const run = await claimedRun();
    const error = { name: "Error", message: "card declined", code: "E_CARD" };
    const written = await checkpoint(db.pool, {
      runId: run.id, fencingToken: run.fencingToken, seq: 1, name: "charge", kind: "step", status: "failed", error, workerId,
    });
    expect(written).not.toBeNull();
    const [saved] = await loadSteps(db.pool, run.id);
    expect(saved).toMatchObject({ status: "failed", error });
    const history = await db.pool.query("select type from tenaz.history where run_id = $1 and seq = 1", [run.id]);
    expect(history.rows).toEqual([{ type: "step_failed" }]);
  });

  it("loads steps in sequence order", async () => {
    const run = await claimedRun();
    for (const seq of [3, 1, 2]) await completed(run, seq, seq);
    expect((await loadSteps(db.pool, run.id)).map((s) => s.seq)).toEqual([1, 2, 3]);
  });

  it("refuses an output that cannot be stored, before writing anything", async () => {
    const run = await claimedRun();
    await expect(completed(run, 1, { when: new Date(Number.NaN) })).rejects.toThrow(/Invalid Date/);
    expect(await loadSteps(db.pool, run.id)).toEqual([]);
  });
});

describe("recordAttempt", () => {
  it("numbers failed attempts per step and logs them", async () => {
    const run = await claimedRun();
    const attempt = (seq: number) =>
      recordAttempt(db.pool, { runId: run.id, fencingToken: run.fencingToken, seq, error: { name: "Error", message: `seq ${seq}` }, workerId });
    expect(await attempt(1)).toBe(1);
    expect(await attempt(1)).toBe(2);
    expect(await attempt(2)).toBe(1);

    const history = await db.pool.query("select seq, data from tenaz.history where run_id = $1 and type = 'step_attempt_failed' order by id", [run.id]);
    expect(history.rows).toEqual([
      { seq: 1, data: { attempt: 1 } },
      { seq: 1, data: { attempt: 2 } },
      { seq: 2, data: { attempt: 1 } },
    ]);
  });

  it("rejects a stale token", async () => {
    const run = await claimedRun();
    await reclaim(run);
    expect(
      await recordAttempt(db.pool, { runId: run.id, fencingToken: run.fencingToken, seq: 1, error: { name: "Error", message: "x" }, workerId }),
    ).toBeNull();
  });
});
