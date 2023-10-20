import { useTestDatabase } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import pg from "pg";
import { beforeAll, describe, expect, it } from "vitest";
import {
  claimRuns,
  ensureTenant,
  finishRun,
  getRun,
  heartbeat,
  reapExpiredLeases,
  recordHistory,
  releaseRun,
  startRun,
  type ClaimedRun,
} from "../../src/index.ts";

const db = useTestDatabase();

let tenantId: string;
beforeAll(async () => {
  tenantId = await ensureTenant(db.pool, "lease-tests");
});

const workerId = randomUUID();

async function claimedRun(leaseMs = 30_000): Promise<ClaimedRun & { queue: string }> {
  const queue = `q-${randomUUID()}`;
  await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "wf", workflowVersion: "1", input: null });
  const [run] = await claimRuns(db.pool, { queue, limit: 1, workerId, leaseMs, workflows: [{ name: "wf", version: "1" }] });
  return { ...run!, queue };
}

async function expire(runId: string): Promise<void> {
  await db.pool.query("update tenaz.runs set lease_expires_at = now() - interval '1 second' where id = $1", [runId]);
}

const historyTypes = async (runId: string) =>
  (await db.pool.query<{ type: string }>("select type from tenaz.history where run_id = $1 order by id", [runId])).rows.map((r) => r.type);

describe("heartbeat", () => {
  it("extends the lease of runs the worker still owns", async () => {
    const run = await claimedRun(1_000);
    const alive = await heartbeat(db.pool, { runs: [{ runId: run.id, fencingToken: run.fencingToken }], leaseMs: 60_000 });
    expect(alive).toEqual([{ runId: run.id, cancelRequested: false }]);
    const { rows } = await db.pool.query<{ s: number }>(
      "select extract(epoch from lease_expires_at - now())::float8 as s from tenaz.runs where id = $1",
      [run.id],
    );
    expect(rows[0]?.s).toBeGreaterThan(55);
  });

  it("leaves out runs whose token moved on or that stopped running", async () => {
    const kept = await claimedRun();
    const taken = await claimedRun();
    const finished = await claimedRun();
    await db.pool.query("update tenaz.runs set fencing_token = fencing_token + 1 where id = $1", [taken.id]);
    await finishRun(db.pool, { runId: finished.id, fencingToken: finished.fencingToken, status: "succeeded", output: 1 });

    const alive = await heartbeat(db.pool, {
      runs: [kept, taken, finished].map((r) => ({ runId: r.id, fencingToken: r.fencingToken })),
      leaseMs: 30_000,
    });
    expect(alive.map((a) => a.runId)).toEqual([kept.id]);
  });

  it("reports a cancel request", async () => {
    const run = await claimedRun();
    await db.pool.query("update tenaz.runs set cancel_requested = true where id = $1", [run.id]);
    const alive = await heartbeat(db.pool, { runs: [{ runId: run.id, fencingToken: run.fencingToken }], leaseMs: 30_000 });
    expect(alive).toEqual([{ runId: run.id, cancelRequested: true }]);
  });

  it("does nothing for an empty list", async () => {
    expect(await heartbeat(db.pool, { runs: [], leaseMs: 30_000 })).toEqual([]);
  });
});

describe("reapExpiredLeases", () => {
  it("puts a run with an expired lease back to pending and counts the recovery", async () => {
    const run = await claimedRun();
    await expire(run.id);
    const reaped = await reapExpiredLeases(db.pool);
    expect(reaped).toContainEqual({ runId: run.id, status: "pending", recoveries: 1 });

    const after = await getRun(db.pool, run.id);
    expect(after).toMatchObject({ status: "pending", recoveries: 1, leaseOwner: null, leaseExpiresAt: null, fencingToken: 1n });
    expect(await historyTypes(run.id)).toEqual(["run_created", "run_claimed", "run_recovered"]);
  });

  it("uses the database clock: a short lease expires without any help", async () => {
    const run = await claimedRun(50);
    await new Promise((resolve) => setTimeout(resolve, 150));
    expect((await reapExpiredLeases(db.pool)).map((r) => r.runId)).toContain(run.id);
  });

  it("leaves live leases alone", async () => {
    const run = await claimedRun();
    expect((await reapExpiredLeases(db.pool)).map((r) => r.runId)).not.toContain(run.id);
    expect((await getRun(db.pool, run.id))?.status).toBe("running");
  });

  it("fails the run once it has been recovered too many times", async () => {
    const run = await claimedRun();
    await db.pool.query("update tenaz.runs set recoveries = max_recoveries where id = $1", [run.id]);
    await expire(run.id);
    expect(await reapExpiredLeases(db.pool)).toContainEqual({ runId: run.id, status: "failed", recoveries: 11 });

    const after = await getRun(db.pool, run.id);
    expect(after).toMatchObject({ status: "failed", leaseOwner: null });
    expect(after?.error?.code).toBe("max_recoveries_exceeded");
    expect(after?.finishedAt).toBeInstanceOf(Date);
    expect((await historyTypes(run.id)).at(-1)).toBe("run_failed");
  });

  it("skips a run another session has locked, and takes it next time", async () => {
    const run = await claimedRun();
    await expire(run.id);
    const other = await db.pool.connect();
    try {
      await other.query("begin");
      await other.query("select 1 from tenaz.runs where id = $1 for update", [run.id]);
      expect((await reapExpiredLeases(db.pool)).map((r) => r.runId)).not.toContain(run.id);
      await other.query("commit");
    } finally {
      other.release();
    }
    expect((await reapExpiredLeases(db.pool)).map((r) => r.runId)).toContain(run.id);
  });

  it("is safe to run from many workers at once", async () => {
    const runs = await Promise.all(Array.from({ length: 30 }, () => claimedRun()));
    for (const run of runs) await expire(run.id);
    const results = await Promise.all(Array.from({ length: 5 }, () => reapExpiredLeases(db.pool, { limit: 7 })));
    const again = await reapExpiredLeases(db.pool);
    const reapedIds = [...results.flat(), ...again].map((r) => r.runId).filter((id) => runs.some((run) => run.id === id));
    expect(reapedIds.sort()).toEqual(runs.map((r) => r.id).sort());
  });
});

describe("finishRun", () => {
  it("records the output and ends the lease", async () => {
    const run = await claimedRun();
    expect(await finishRun(db.pool, { runId: run.id, fencingToken: run.fencingToken, status: "succeeded", output: { ok: true }, workerId })).toBe(true);
    const after = await getRun(db.pool, run.id);
    expect(after).toMatchObject({ status: "succeeded", output: { ok: true }, error: null, leaseOwner: null, leaseExpiresAt: null });
    expect(after?.finishedAt).toBeInstanceOf(Date);
    expect((await historyTypes(run.id)).at(-1)).toBe("run_succeeded");
  });

  it("records an error for a failed run", async () => {
    const run = await claimedRun();
    const error = { name: "StepError", message: "boom", code: "E_BOOM" };
    await finishRun(db.pool, { runId: run.id, fencingToken: run.fencingToken, status: "failed", error });
    expect(await getRun(db.pool, run.id)).toMatchObject({ status: "failed", error, output: null });
  });

  it("refuses a stale token and a second finish", async () => {
    const run = await claimedRun();
    await db.pool.query("update tenaz.runs set fencing_token = fencing_token + 1 where id = $1", [run.id]);
    expect(await finishRun(db.pool, { runId: run.id, fencingToken: run.fencingToken, status: "succeeded", output: 1 })).toBe(false);

    const fresh = await claimedRun();
    expect(await finishRun(db.pool, { runId: fresh.id, fencingToken: fresh.fencingToken, status: "succeeded", output: 1 })).toBe(true);
    expect(await finishRun(db.pool, { runId: fresh.id, fencingToken: fresh.fencingToken, status: "succeeded", output: 2 })).toBe(false);
    expect((await getRun(db.pool, fresh.id))?.output).toBe(1);
  });
});

describe("releaseRun", () => {
  it("gives the run back as pending without counting a recovery, and wakes listeners", async () => {
    const run = await claimedRun();
    const listener = new pg.Client({ connectionString: db.url });
    await listener.connect();
    const payloads: string[] = [];
    listener.on("notification", (msg) => payloads.push(msg.payload ?? ""));
    await listener.query("listen tenaz_runs");
    try {
      expect(await releaseRun(db.pool, { runId: run.id, fencingToken: run.fencingToken, workerId })).toBe(true);
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(payloads).toContain(run.queue);
    } finally {
      await listener.end();
    }
    expect(await getRun(db.pool, run.id)).toMatchObject({ status: "pending", recoveries: 0, leaseOwner: null });
    expect((await historyTypes(run.id)).at(-1)).toBe("run_released");
    expect(await releaseRun(db.pool, { runId: run.id, fencingToken: run.fencingToken })).toBe(false);
  });
});

describe("recordHistory", () => {
  it("adds an event for a run with its tenant", async () => {
    const run = await claimedRun();
    await recordHistory(db.pool, { runId: run.id, type: "lease_lost", fencingToken: run.fencingToken, workerId, data: { via: "heartbeat" } });
    const { rows } = await db.pool.query(
      "select tenant_id, type, fencing_token, worker_id, data from tenaz.history where run_id = $1 and type = 'lease_lost'",
      [run.id],
    );
    expect(rows).toEqual([{ tenant_id: tenantId, type: "lease_lost", fencing_token: "1", worker_id: workerId, data: { via: "heartbeat" } }]);
  });
});
