import { useTestDatabase } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { beforeAll, describe, expect, it } from "vitest";
import {
  claimRuns,
  ensureTenant,
  finishRun,
  getRun,
  startChild,
  startRun,
  startWait,
  suspendWaiting,
  wakeStrandedRuns,
  type ClaimedRun,
} from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 10 });
const workerId = randomUUID();

let tenantId: string;
beforeAll(async () => {
  tenantId = await ensureTenant(db.pool, "wakeup-tests");
});

async function claimed(queue = `q-${randomUUID()}`): Promise<ClaimedRun> {
  await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "wf", workflowVersion: "1", input: null });
  const [run] = await claimRuns(db.pool, { queue, limit: 1, workerId, leaseMs: 30_000, workflows: [{ name: "wf", version: "1" }] });
  return run!;
}

const lease = (run: ClaimedRun) => ({ runId: run.id, fencingToken: run.fencingToken, workerId });

/** A parent waiting (suspended) for one child, and the child claimed by a worker. */
async function parentWaitingForChild(): Promise<{ parent: ClaimedRun; child: ClaimedRun }> {
  const parent = await claimed();
  const queue = `q-${randomUUID()}`;
  const started = await startChild(db.pool, {
    ...lease(parent), seq: 1, name: "kid", idempotencyKey: `${parent.id}:1`, workflowName: "wf", workflowVersion: "1", input: null, queue, mode: "wait",
  });
  expect(started.status).toBe("started");
  expect(await suspendWaiting(db.pool, { ...lease(parent), status: "waiting", wakeAt: null, signalNames: [], childKeys: [`${parent.id}:1`], reason: "child" })).toBe("suspended");
  const [child] = await claimRuns(db.pool, { queue, limit: 1, workerId, leaseMs: 30_000, workflows: [{ name: "wf", version: "1" }] });
  return { parent, child: child! };
}

describe("waking parents", () => {
  it("finishing a child wakes its waiting parent in the same transaction", async () => {
    const { parent, child } = await parentWaitingForChild();
    expect(await finishRun(db.pool, { ...lease(child), status: "succeeded", output: 1 })).toBe(true);
    expect((await getRun(db.pool, parent.id))?.status).toBe("pending");
  });
});

describe("wakeStrandedRuns", () => {
  it("wakes a parent left waiting although its child has finished", async () => {
    const { parent, child } = await parentWaitingForChild();
    // The child's finish committed, but the wake-up never happened (the connection died in between).
    await db.pool.query("update tenaz.runs set status = 'succeeded', output = '1', lease_owner = null, finished_at = now() where id = $1", [child.id]);
    expect((await getRun(db.pool, parent.id))?.status).toBe("waiting");

    expect(await wakeStrandedRuns(db.pool)).toContain(parent.id);
    expect((await getRun(db.pool, parent.id))?.status).toBe("pending");
    const history = await db.pool.query("select data from tenaz.history where run_id = $1 and type = 'run_woken'", [parent.id]);
    expect(history.rows).toEqual([{ data: { by: "repair" } }]);
  });

  it("wakes a run left waiting although a signal it waits for is there", async () => {
    const run = await claimed();
    await startWait(db.pool, { ...lease(run), seq: 1, name: "go", kind: "wait", wakeAt: null });
    expect(await suspendWaiting(db.pool, { ...lease(run), status: "waiting", wakeAt: null, signalNames: ["go"], reason: "signal" })).toBe("suspended");
    await db.pool.query("insert into tenaz.signals (run_id, name, payload) values ($1, 'go', 'null')", [run.id]);

    expect(await wakeStrandedRuns(db.pool)).toContain(run.id);
    expect((await getRun(db.pool, run.id))?.status).toBe("pending");
  });

  it("leaves runs alone that have nothing to wake for", async () => {
    const run = await claimed();
    await startWait(db.pool, { ...lease(run), seq: 1, name: "go", kind: "wait", wakeAt: null });
    await suspendWaiting(db.pool, { ...lease(run), status: "waiting", wakeAt: null, signalNames: ["go"], reason: "signal" });
    await db.pool.query("insert into tenaz.signals (run_id, name, payload) values ($1, 'other', 'null')", [run.id]);
    expect(await wakeStrandedRuns(db.pool)).not.toContain(run.id);
    expect((await getRun(db.pool, run.id))?.status).toBe("waiting");
  });
});
