import { useTestDatabase } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import pg from "pg";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  defineWorkflow,
  RunFailedError,
  RunNotFoundError,
  silentLogger,
  Tenaz,
  WaitTimeoutError,
  type Workflow,
} from "../../src/index.ts";

const db = useTestDatabase();

const greet = defineWorkflow({ name: "greet", version: "1" }, async (ctx, input: { name: string }) => {
  const greeting = await ctx.step("compose", () => `Hello, ${input.name}`);
  return { greeting, length: greeting.length };
});

const explode = defineWorkflow({ name: "explode", version: "1" }, async (ctx) => {
  await ctx.step("fuse", () => {
    throw Object.assign(new Error("kaboom"), { code: "E_FUSE" });
  });
});

let tenaz: Tenaz;
beforeAll(() => {
  tenaz = new Tenaz({ connectionString: db.url, tenant: "client-tests", logger: silentLogger });
});
afterAll(async () => {
  await tenaz.close();
});

function workOn(client: Tenaz, queue: string, workflows: Workflow<never, unknown>[]) {
  const worker = client.worker({ queue, workflows, pollMs: 100 });
  void worker.run();
  return worker;
}

describe("Tenaz client", () => {
  it("starts a run and waits for its typed result", async () => {
    const queue = `q-${randomUUID()}`;
    workOn(tenaz, queue, [greet]);
    const run = await tenaz.start(greet, { name: "Ana" }, { queue });
    expect(run.created).toBe(true);
    const result = await run.result({ timeoutMs: 10_000 });
    expect(result).toEqual({ greeting: "Hello, Ana", length: 10 });
  });

  it("returns the first run for a repeated idempotency key", async () => {
    const queue = `q-${randomUUID()}`;
    const first = await tenaz.start(greet, { name: "Ben" }, { queue, idempotencyKey: "greet:ben" });
    const again = await tenaz.start(greet, { name: "Someone else" }, { queue, idempotencyKey: "greet:ben" });
    expect(again.id).toBe(first.id);
    expect(again.created).toBe(false);
    expect((await tenaz.getRun(first.id))?.input).toEqual({ name: "Ben" });
  });

  it("records the run under its tenant and namespace", async () => {
    const billing = new Tenaz({ connectionString: db.url, tenant: "client-tests", namespace: "billing", logger: silentLogger });
    try {
      const run = await billing.start(greet, { name: "Cy" }, { queue: `q-${randomUUID()}`, priority: 3 });
      const record = await billing.getRun(run.id);
      expect(record).toMatchObject({ namespace: "billing", priority: 3, workflowName: "greet", workflowVersion: "1" });
      const tenant = await db.pool.query("select name from tenaz.tenants where id = $1", [record?.tenantId]);
      expect(tenant.rows).toEqual([{ name: "client-tests" }]);
    } finally {
      await billing.close();
    }
  });

  it("raises RunFailedError with the stored error when the run fails", async () => {
    const queue = `q-${randomUUID()}`;
    workOn(tenaz, queue, [explode]);
    const run = await tenaz.start(explode, null, { queue });
    const failure = await run.result({ timeoutMs: 10_000 }).catch((error: unknown) => error);
    expect(failure).toBeInstanceOf(RunFailedError);
    expect(failure).toMatchObject({ runId: run.id, status: "failed", error: { name: "StepError", code: "E_FUSE" } });
  });

  it("raises WaitTimeoutError when the run does not finish in time", async () => {
    const run = await tenaz.start(greet, { name: "Nobody works this queue" }, { queue: `q-${randomUUID()}` });
    await expect(run.result({ timeoutMs: 200, pollMs: 50 })).rejects.toBeInstanceOf(WaitTimeoutError);
  });

  it("stops waiting when the caller aborts", async () => {
    const run = await tenaz.start(greet, { name: "Abort" }, { queue: `q-${randomUUID()}` });
    const controller = new AbortController();
    const waiting = run.result({ signal: controller.signal });
    controller.abort(new Error("caller gave up"));
    await expect(waiting).rejects.toThrow("caller gave up");
  });

  it("raises RunNotFoundError for an unknown run", async () => {
    await expect(tenaz.result(randomUUID())).rejects.toBeInstanceOf(RunNotFoundError);
    expect(await tenaz.getRun("not-an-id")).toBeNull();
  });

  it("works with a pool the application owns, and leaves it open on close", async () => {
    const pool = new pg.Pool({ connectionString: db.url, max: 4 });
    const client = new Tenaz({ pool, tenant: "client-tests", logger: silentLogger });
    const queue = `q-${randomUUID()}`;
    workOn(client, queue, [greet]);
    const run = await client.start(greet, { name: "Pool" }, { queue });
    expect(await run.result({ timeoutMs: 10_000 })).toMatchObject({ greeting: "Hello, Pool" });
    await client.close();
    expect((await pool.query("select 1 as ok")).rows).toEqual([{ ok: 1 }]);
    await pool.end();
  });

  it("stops its workers when closed", async () => {
    const client = new Tenaz({ connectionString: db.url, tenant: "client-tests", logger: silentLogger });
    const worker = workOn(client, `q-${randomUUID()}`, [greet]);
    await client.close();
    expect(worker.state).toBe("stopped");
    await expect(client.start(greet, { name: "late" })).rejects.toThrow(/closed/);
  });

  it("needs a connection string or a pool", () => {
    expect(() => new Tenaz({})).toThrow(/connectionString or pool/);
  });
});
