import { useTestDatabase } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { beforeAll, describe, expect, it } from "vitest";
import {
  claimRuns,
  consumeSignal,
  decode,
  ensureTenant,
  getRun,
  sendSignal,
  startRun,
  startWait,
  suspendWaiting,
  type ClaimedRun,
} from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 10 });
const workerId = randomUUID();

let tenantId: string;
beforeAll(async () => {
  tenantId = await ensureTenant(db.pool, "signal-tests");
});

/** A claimed run whose step 1 is a pending wait for the "go" signal. */
async function waitingForGo(timeoutMs: number | null = null): Promise<ClaimedRun & { queue: string }> {
  const queue = `q-${randomUUID()}`;
  await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "wf", workflowVersion: "1", input: null });
  const [run] = await claimRuns(db.pool, { queue, limit: 1, workerId, leaseMs: 30_000, workflows: [{ name: "wf", version: "1" }] });
  const lease = { runId: run!.id, fencingToken: run!.fencingToken, workerId };
  await startWait(db.pool, { ...lease, seq: 1, name: "go", kind: "wait", ...(timeoutMs === null ? { wakeAt: null } : { delayMs: timeoutMs }) });
  return { ...run!, queue };
}

const lease = (run: ClaimedRun) => ({ runId: run.id, fencingToken: run.fencingToken, workerId });

describe("the lost-wakeup rule (design 3.7)", () => {
  it("does not suspend when a signal commits while the receiver waits for the run's lock", async () => {
    const run = await waitingForGo();
    expect((await consumeSignal(db.pool, { ...lease(run), seq: 1, signal: "go" })).status).toBe("waiting");

    // A sender holds the run's lock and is about to insert a signal.
    const sender = await db.pool.connect();
    try {
      await sender.query("begin");
      await sender.query("select 1 from tenaz.runs where id = $1 for update", [run.id]);

      // The receiver decides to suspend; it has to wait for the sender's lock.
      const suspending = suspendWaiting(db.pool, { ...lease(run), status: "waiting", wakeAt: null, signalNames: ["go"], reason: "signal" });
      await new Promise((resolve) => setTimeout(resolve, 200));

      await sender.query("insert into tenaz.signals (run_id, name, payload) values ($1, 'go', '42')", [run.id]);
      await sender.query("update tenaz.runs set status = 'pending' where id = $1 and status = 'waiting'", [run.id]);
      await sender.query("commit");

      // With the lock taken first, the receiver sees the signal and stays running instead of waiting for ever.
      expect(await suspending).toBe("retry");
    } finally {
      sender.release();
    }
    expect((await getRun(db.pool, run.id))?.status).toBe("running");
    const consumed = await consumeSignal(db.pool, { ...lease(run), seq: 1, signal: "go" });
    expect(consumed).toMatchObject({ status: "consumed" });
  });

  it("wakes a run that suspended before the signal arrived", async () => {
    const run = await waitingForGo();
    expect(await suspendWaiting(db.pool, { ...lease(run), status: "waiting", wakeAt: null, signalNames: ["go"], reason: "signal" })).toBe("suspended");
    expect(await getRun(db.pool, run.id)).toMatchObject({ status: "waiting", availableAt: null, leaseOwner: null });

    const sent = await sendSignal(db.pool, { runId: run.id, name: "go", payload: { ok: true } });
    expect(sent).toMatchObject({ duplicate: false, runStatus: "pending" });
    const after = await getRun(db.pool, run.id);
    expect(after?.status).toBe("pending");
    expect(after?.availableAt).toBeInstanceOf(Date);
  });
});

describe("sendSignal", () => {
  it("stores the payload and ignores a repeated dedup key", async () => {
    const run = await waitingForGo();
    const first = await sendSignal(db.pool, { runId: run.id, name: "go", payload: { at: new Date(0), big: 7n }, dedupKey: "evt-1" });
    const again = await sendSignal(db.pool, { runId: run.id, name: "go", payload: "ignored", dedupKey: "evt-1" });
    expect(first?.duplicate).toBe(false);
    expect(again).toMatchObject({ duplicate: true, signalId: first?.signalId });

    const { rows } = await db.pool.query<{ payload: unknown }>("select payload from tenaz.signals where run_id = $1", [run.id]);
    expect(rows.map((r) => decode(r.payload))).toEqual([{ at: new Date(0), big: 7n }]);
    const history = await db.pool.query("select data from tenaz.history where run_id = $1 and type = 'signal_received'", [run.id]);
    expect(history.rows).toHaveLength(1);
  });

  it("returns null for a run that does not exist", async () => {
    expect(await sendSignal(db.pool, { runId: randomUUID(), name: "go", payload: null })).toBeNull();
  });
});

describe("consumeSignal", () => {
  it("hands out signals oldest first, each to one wait", async () => {
    const run = await waitingForGo();
    await startWait(db.pool, { ...lease(run), seq: 2, name: "go", kind: "wait", wakeAt: null });
    await sendSignal(db.pool, { runId: run.id, name: "go", payload: "first" });
    await sendSignal(db.pool, { runId: run.id, name: "go", payload: "second" });

    const a = await consumeSignal(db.pool, { ...lease(run), seq: 1, signal: "go" });
    const b = await consumeSignal(db.pool, { ...lease(run), seq: 2, signal: "go" });
    expect(a.status === "consumed" && decode(a.encodedPayload)).toBe("first");
    expect(b.status === "consumed" && decode(b.encodedPayload)).toBe("second");

    const { rows } = await db.pool.query("select consumed_by_seq from tenaz.signals where run_id = $1 order by created_at", [run.id]);
    expect(rows).toEqual([{ consumed_by_seq: 1 }, { consumed_by_seq: 2 }]);
    const steps = await db.pool.query("select seq, status from tenaz.steps where run_id = $1 order by seq", [run.id]);
    expect(steps.rows).toEqual([{ seq: 1, status: "completed" }, { seq: 2, status: "completed" }]);
  });

  it("times out with null once the wake time has passed", async () => {
    const run = await waitingForGo(50);
    await new Promise((resolve) => setTimeout(resolve, 120));
    expect(await consumeSignal(db.pool, { ...lease(run), seq: 1, signal: "go" })).toMatchObject({ status: "timed_out" });
    const { rows } = await db.pool.query("select status, output from tenaz.steps where run_id = $1", [run.id]);
    expect(rows).toEqual([{ status: "completed", output: null }]);
  });

  it("reports a lost lease", async () => {
    const run = await waitingForGo();
    await db.pool.query("update tenaz.runs set fencing_token = fencing_token + 1 where id = $1", [run.id]);
    expect(await consumeSignal(db.pool, { ...lease(run), seq: 1, signal: "go" })).toEqual({ status: "lease_lost" });
  });
});
