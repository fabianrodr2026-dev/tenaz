import { claimRuns, ensureTenant, getRun, startRun, type Queryable, type RunRecord } from "@tenaz/core";
import { useTestDatabase, waitFor } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import pg from "pg";
import { afterEach, beforeAll, describe, expect, it } from "vitest";
import { defineWorkflow, silentLogger, Worker, type RunFinished, type Workflow, type WorkerOptions } from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 20 });

let tenantId: string;
beforeAll(async () => {
  tenantId = await ensureTenant(db.pool, "worker-tests");
});

const workers: Worker[] = [];
afterEach(async () => {
  await Promise.all(workers.splice(0).map((w) => w.stop()));
});

function startWorker(options: Partial<WorkerOptions> & Pick<WorkerOptions, "workflows" | "queue">): { worker: Worker; done: Promise<void>; finished: RunFinished[] } {
  const finished: RunFinished[] = [];
  const worker = new Worker({
    db: db.pool,
    createListenClient: () => new pg.Client({ connectionString: db.url }),
    logger: silentLogger,
    pollMs: 200,
    reaperMs: 200,
    onRunFinished: (event) => finished.push(event),
    ...options,
  });
  workers.push(worker);
  return { worker, done: worker.run(), finished };
}

async function start(workflow: Workflow<never, unknown>, queue: string, input: unknown = null): Promise<string> {
  const { id } = await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: workflow.name, workflowVersion: workflow.version, input });
  return id;
}

async function finalRun(id: string, timeoutMs = 10_000): Promise<RunRecord> {
  return waitFor(
    async () => {
      const run = await getRun(db.pool, id);
      return run && ["succeeded", "failed", "cancelled"].includes(run.status) ? run : undefined;
    },
    { timeoutMs, what: `run ${id} to finish` },
  );
}

const echo = defineWorkflow({ name: "echo", version: "1" }, async (ctx, input: unknown) => ctx.step("echo", () => input));

describe("Worker", () => {
  it("executes runs started before and after it starts", async () => {
    const queue = `q-${randomUUID()}`;
    const before = await Promise.all([1, 2, 3].map((n) => start(echo, queue, n)));
    startWorker({ queue, workflows: [echo] });
    const after = await Promise.all([4, 5, 6].map((n) => start(echo, queue, n)));

    const runs = await Promise.all([...before, ...after].map((id) => finalRun(id)));
    expect(runs.map((r) => [r.status, r.output])).toEqual([1, 2, 3, 4, 5, 6].map((n) => ["succeeded", n]));
    expect(runs.every((r) => r.claims === 1)).toBe(true);
  });

  it("wakes on NOTIFY instead of waiting for the next poll", async () => {
    const queue = `q-${randomUUID()}`;
    const { worker } = startWorker({ queue, workflows: [echo], pollMs: 60_000 });
    await waitFor(() => (worker.listening ? true : undefined), { what: "the LISTEN connection" });
    const startedAt = Date.now();
    const id = await start(echo, queue, "fast");
    await finalRun(id, 5_000);
    expect(Date.now() - startedAt).toBeLessThan(3_000);
  });

  it("still finds work by polling when LISTEN is off", async () => {
    const queue = `q-${randomUUID()}`;
    startWorker({ queue, workflows: [echo], createListenClient: undefined, pollMs: 50 });
    expect((await finalRun(await start(echo, queue, "polled"))).output).toBe("polled");
  });

  it("never runs more than its concurrency at once", async () => {
    const queue = `q-${randomUUID()}`;
    let active = 0;
    let peak = 0;
    const gate = Promise.withResolvers<void>();
    const slow = defineWorkflow({ name: "slow", version: "1" }, async (ctx) =>
      ctx.step("hold", async () => {
        active++;
        peak = Math.max(peak, active);
        await gate.promise;
        active--;
        return "ok";
      }),
    );
    const ids = await Promise.all(Array.from({ length: 10 }, () => start(slow, queue)));
    const { worker } = startWorker({ queue, workflows: [slow], concurrency: 3 });

    await waitFor(() => (active === 3 ? true : undefined), { what: "three runs in flight" });
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect(worker.inFlight).toBe(3);
    gate.resolve();
    await Promise.all(ids.map((id) => finalRun(id)));
    expect(peak).toBe(3);
  });

  it("only claims its own queue and the versions it registered", async () => {
    const queue = `q-${randomUUID()}`;
    const v2 = defineWorkflow({ name: "echo", version: "2" }, () => "v2");
    const other = await start(echo, `${queue}-other`);
    const newer = await start(v2, queue);
    const mine = await start(echo, queue, "mine");
    startWorker({ queue, workflows: [echo] });

    await finalRun(mine);
    await new Promise((resolve) => setTimeout(resolve, 300));
    expect((await getRun(db.pool, other))?.status).toBe("pending");
    expect((await getRun(db.pool, newer))?.status).toBe("pending");
  });

  it("keeps a long step's lease alive with heartbeats", async () => {
    const queue = `q-${randomUUID()}`;
    const long = defineWorkflow({ name: "long", version: "1" }, async (ctx) =>
      ctx.step("wait", () => new Promise((resolve) => setTimeout(() => resolve("done"), 1_200))),
    );
    const id = await start(long, queue);
    startWorker({ queue, workflows: [long], leaseMs: 400, heartbeatMs: 100, reaperMs: 50 });
    expect(await finalRun(id)).toMatchObject({ status: "succeeded", claims: 1, recoveries: 0 });
  });

  it("aborts a run when a heartbeat shows the lease was taken", async () => {
    const queue = `q-${randomUUID()}`;
    let aborted = false;
    const stuck = defineWorkflow({ name: "stuck", version: "1" }, async (ctx) =>
      ctx.step("hold", ({ signal }) => new Promise((resolve) => signal.addEventListener("abort", () => {
        aborted = true;
        resolve("late");
      }))),
    );
    const id = await start(stuck, queue);
    const { finished } = startWorker({ queue, workflows: [stuck], heartbeatMs: 100 });
    await waitFor(async () => ((await getRun(db.pool, id))?.status === "running" ? true : undefined));
    await db.pool.query("update tenaz.runs set fencing_token = fencing_token + 1 where id = $1", [id]);

    await waitFor(() => (finished.length === 1 ? true : undefined), { what: "the run to stop" });
    expect(aborted).toBe(true);
    expect(finished[0]).toMatchObject({ runId: id, outcome: "lease_lost" });
  });

  it("stops a run on its own when it cannot heartbeat for a whole lease", async () => {
    const queue = `q-${randomUUID()}`;
    let broken = false;
    const flaky: Queryable = {
      query: (text, values) => (broken ? Promise.reject(new Error("network down")) : db.pool.query(text, values)),
    };
    let aborted = false;
    const stuck = defineWorkflow({ name: "self-fence", version: "1" }, async (ctx) =>
      ctx.step("hold", ({ signal }) => new Promise((resolve) => signal.addEventListener("abort", () => {
        aborted = true;
        resolve("late");
      }))),
    );
    await start(stuck, queue);
    const { worker } = startWorker({ queue, workflows: [stuck], db: flaky, createListenClient: undefined, leaseMs: 300, heartbeatMs: 100 });
    await waitFor(() => (worker.inFlight === 1 ? true : undefined));
    broken = true;
    await waitFor(() => (aborted ? true : undefined), { timeoutMs: 3_000, what: "the worker to fence itself" });
  });

  it("lets in-flight runs finish when stopped", async () => {
    const queue = `q-${randomUUID()}`;
    const quick = defineWorkflow({ name: "quick", version: "1" }, async (ctx) =>
      ctx.step("wait", () => new Promise((resolve) => setTimeout(() => resolve("finished"), 300))),
    );
    const id = await start(quick, queue);
    const { worker, done } = startWorker({ queue, workflows: [quick], shutdownGraceMs: 5_000 });
    await waitFor(() => (worker.inFlight === 1 ? true : undefined));
    await worker.stop();
    await done;
    expect((await getRun(db.pool, id))?.status).toBe("succeeded");
  });

  it("gives runs back after the grace period, for another worker to finish", async () => {
    const queue = `q-${randomUUID()}`;
    let firstCall = true;
    const sticky = defineWorkflow({ name: "sticky", version: "1" }, async (ctx) =>
      ctx.step("hold", () => {
        if (firstCall) {
          firstCall = false;
          return new Promise(() => {});
        }
        return "second worker";
      }),
    );
    const id = await start(sticky, queue);
    const first = startWorker({ queue, workflows: [sticky], shutdownGraceMs: 100 });
    await waitFor(() => (first.worker.inFlight === 1 ? true : undefined));
    await first.worker.stop();

    expect(await getRun(db.pool, id)).toMatchObject({ status: "pending", recoveries: 0, leaseOwner: null });
    expect(first.finished).toEqual([expect.objectContaining({ runId: id, outcome: "stopped" })]);
    const history = await db.pool.query<{ type: string }>("select type from tenaz.history where run_id = $1 order by id", [id]);
    expect(history.rows.map((r) => r.type)).toContain("run_released");

    startWorker({ queue, workflows: [sticky] });
    expect(await finalRun(id)).toMatchObject({ status: "succeeded", output: "second worker", claims: 2 });
  });

  it("recovers runs left behind by a worker that died", async () => {
    const queue = `q-${randomUUID()}`;
    const id = await start(echo, queue, "recovered");
    await claimRuns(db.pool, { queue, limit: 1, workerId: randomUUID(), leaseMs: 100, workflows: [echo] });
    startWorker({ queue, workflows: [echo], reaperMs: 50 });
    expect(await finalRun(id)).toMatchObject({ status: "succeeded", output: "recovered", recoveries: 1, claims: 2 });
  });

  it("runs only once", async () => {
    const { worker } = startWorker({ queue: `q-${randomUUID()}`, workflows: [echo] });
    await expect(worker.run()).rejects.toThrow(/once/);
  });

  it("checks its options", () => {
    const base = { db: db.pool, queue: "q", workflows: [echo] };
    expect(() => new Worker({ ...base, workflows: [] })).toThrow(/workflow/);
    expect(() => new Worker({ ...base, concurrency: 0 })).toThrow(/concurrency/);
    expect(() => new Worker({ ...base, leaseMs: 1_000, heartbeatMs: 1_000 })).toThrow(/heartbeat/);
  });
});
