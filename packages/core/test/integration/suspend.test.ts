import { useTestDatabase } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { beforeAll, describe, expect, it } from "vitest";
import {
  claimRuns,
  ensureTenant,
  getRun,
  loadAttempts,
  recordAttempt,
  startRun,
  suspendRun,
  type ClaimedRun,
} from "../../src/index.ts";

const db = useTestDatabase();
const workerId = randomUUID();

let tenantId: string;
beforeAll(async () => {
  tenantId = await ensureTenant(db.pool, "suspend-tests");
});

async function claimedRun(): Promise<ClaimedRun & { queue: string }> {
  const queue = `q-${randomUUID()}`;
  await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "wf", workflowVersion: "1", input: null });
  const [run] = await claimRuns(db.pool, { queue, limit: 1, workerId, leaseMs: 30_000, workflows: [{ name: "wf", version: "1" }] });
  return { ...run!, queue };
}

describe("suspendRun", () => {
  it("gives up the lease and makes the run claimable again after the delay, by database time", async () => {
    const run = await claimedRun();
    const suspended = await suspendRun(db.pool, {
      runId: run.id, fencingToken: run.fencingToken, workerId, status: "sleeping", delayMs: 60_000, reason: "retry",
    });
    expect(suspended).not.toBeNull();

    const after = await getRun(db.pool, run.id);
    expect(after).toMatchObject({ status: "sleeping", leaseOwner: null, leaseExpiresAt: null, fencingToken: 1n, recoveries: 0 });
    const { rows } = await db.pool.query<{ s: number }>(
      "select extract(epoch from available_at - now())::float8 as s from tenaz.runs where id = $1",
      [run.id],
    );
    expect(rows[0]?.s).toBeGreaterThan(55);
    expect(suspended?.availableAt?.getTime()).toBe(after?.availableAt?.getTime());

    const history = await db.pool.query("select type, data from tenaz.history where run_id = $1 order by id desc limit 1", [run.id]);
    expect(history.rows[0]).toMatchObject({ type: "run_suspended", data: { status: "sleeping", reason: "retry" } });
    expect(await claimRuns(db.pool, { queue: run.queue, limit: 1, workerId, leaseMs: 30_000, workflows: [{ name: "wf", version: "1" }] })).toEqual([]);
  });

  it("can wait for an exact time or for ever", async () => {
    const atTime = await claimedRun();
    const wakeAt = new Date(Date.now() + 3_600_000);
    await suspendRun(db.pool, { runId: atTime.id, fencingToken: atTime.fencingToken, status: "sleeping", wakeAt, reason: "sleep" });
    expect((await getRun(db.pool, atTime.id))?.availableAt?.getTime()).toBe(wakeAt.getTime());

    const forever = await claimedRun();
    await suspendRun(db.pool, { runId: forever.id, fencingToken: forever.fencingToken, status: "waiting", wakeAt: null, reason: "signal" });
    expect(await getRun(db.pool, forever.id)).toMatchObject({ status: "waiting", availableAt: null });
  });

  it("refuses a stale token", async () => {
    const run = await claimedRun();
    await db.pool.query("update tenaz.runs set fencing_token = fencing_token + 1 where id = $1", [run.id]);
    expect(await suspendRun(db.pool, { runId: run.id, fencingToken: run.fencingToken, status: "sleeping", delayMs: 1, reason: "retry" })).toBeNull();
    expect((await getRun(db.pool, run.id))?.status).toBe("running");
  });
});

describe("loadAttempts", () => {
  it("returns how many attempts each step used and the last error", async () => {
    const run = await claimedRun();
    const fail = (seq: number, message: string) =>
      recordAttempt(db.pool, { runId: run.id, fencingToken: run.fencingToken, seq, error: { name: "Error", message } });
    await fail(1, "first");
    await fail(1, "second");
    await fail(3, "only");

    const attempts = await loadAttempts(db.pool, run.id);
    const summary = [...attempts.entries()].map(([seq, a]) => [seq, a.attempts, a.lastError, a.lastFailedAt instanceof Date]);
    expect(summary).toEqual([
      [1, 2, { name: "Error", message: "second" }, true],
      [3, 1, { name: "Error", message: "only" }, true],
    ]);
  });
});
