import { useTestDatabase } from "@tenaz/testkit";
import pg from "pg";
import { beforeAll, describe, expect, it } from "vitest";
import { ensureTenant, getRun, startRun, type StartRunParams } from "../../src/index.ts";

const db = useTestDatabase();

let tenantId: string;
beforeAll(async () => {
  tenantId = await ensureTenant(db.pool, "start-tests");
});

const params = (overrides: Partial<StartRunParams> = {}): StartRunParams => ({
  tenantId,
  namespace: "default",
  queue: "default",
  workflowName: "orders.ship",
  workflowVersion: "1",
  input: { orderId: 7 },
  ...overrides,
});

describe("ensureTenant", () => {
  it("returns the same id for the same name, even when called at once", async () => {
    const ids = await Promise.all(Array.from({ length: 10 }, () => ensureTenant(db.pool, "acme")));
    expect(new Set(ids).size).toBe(1);
    expect(await ensureTenant(db.pool, "other")).not.toBe(ids[0]);
  });

  it("rejects an empty name", async () => {
    await expect(ensureTenant(db.pool, "")).rejects.toThrow(TypeError);
  });
});

describe("startRun", () => {
  it("creates a pending run with its input and no lease", async () => {
    const input = { orderId: 42, when: new Date("2023-10-07T12:00:00Z"), big: 10n ** 20n, note: undefined };
    const { id, created } = await startRun(db.pool, params({ input, priority: 5 }));
    expect(created).toBe(true);

    const run = await getRun(db.pool, id);
    expect(run).toMatchObject({
      id,
      tenantId,
      status: "pending",
      workflowName: "orders.ship",
      workflowVersion: "1",
      priority: 5,
      fencingToken: 0n,
      claims: 0,
      recoveries: 0,
      leaseOwner: null,
      cancelRequested: false,
    });
    expect(run?.input).toStrictEqual(input);
    expect(run?.availableAt).toBeInstanceOf(Date);
  });

  it("returns the existing run for a repeated idempotency key", async () => {
    const first = await startRun(db.pool, params({ idempotencyKey: "order-1" }));
    const second = await startRun(db.pool, params({ idempotencyKey: "order-1", input: { orderId: 999 } }));
    expect(second).toEqual({ id: first.id, created: false });
    expect((await getRun(db.pool, first.id))?.input).toEqual({ orderId: 7 });

    const events = await db.pool.query("select type from tenaz.history where run_id = $1", [first.id]);
    expect(events.rows).toEqual([{ type: "run_created" }]);
  });

  it("creates exactly one run when many callers use the same key at once", async () => {
    const results = await Promise.all(
      Array.from({ length: 20 }, () => startRun(db.pool, params({ idempotencyKey: "race-1" }))),
    );
    expect(new Set(results.map((r) => r.id)).size).toBe(1);
    expect(results.filter((r) => r.created)).toHaveLength(1);
  });

  it("scopes the key to the tenant and namespace", async () => {
    const otherTenant = await ensureTenant(db.pool, "start-tests-2");
    const a = await startRun(db.pool, params({ idempotencyKey: "shared" }));
    const b = await startRun(db.pool, params({ idempotencyKey: "shared", namespace: "billing" }));
    const c = await startRun(db.pool, params({ idempotencyKey: "shared", tenantId: otherTenant }));
    expect(new Set([a.id, b.id, c.id]).size).toBe(3);
  });

  it("always creates a new run without a key", async () => {
    const a = await startRun(db.pool, params());
    const b = await startRun(db.pool, params());
    expect(a.id).not.toBe(b.id);
    expect(a.created && b.created).toBe(true);
  });

  it("records run_created in the history with the workflow and queue", async () => {
    const { id } = await startRun(db.pool, params({ queue: "emails" }));
    const { rows } = await db.pool.query("select tenant_id, type, data from tenaz.history where run_id = $1", [id]);
    expect(rows).toEqual([
      { tenant_id: tenantId, type: "run_created", data: { workflow: "orders.ship", version: "1", queue: "emails" } },
    ]);
  });

  it("notifies listeners on tenaz_runs with the queue, only when a run is created", async () => {
    const listener = new pg.Client({ connectionString: db.url });
    await listener.connect();
    const payloads: string[] = [];
    listener.on("notification", (msg) => {
      if (msg.channel === "tenaz_runs") payloads.push(msg.payload ?? "");
    });
    await listener.query("listen tenaz_runs");
    try {
      await startRun(db.pool, params({ queue: "q-notify", idempotencyKey: "notify-1" }));
      await startRun(db.pool, params({ queue: "q-notify", idempotencyKey: "notify-1" }));
      await listener.query("select 1"); // let pending notifications arrive
      await new Promise((resolve) => setTimeout(resolve, 100));
      expect(payloads).toEqual(["q-notify"]);
    } finally {
      await listener.end();
    }
  });

  it("rejects missing names and a non-integer priority", async () => {
    await expect(startRun(db.pool, params({ workflowName: "" }))).rejects.toThrow(TypeError);
    await expect(startRun(db.pool, params({ queue: "" }))).rejects.toThrow(TypeError);
    await expect(startRun(db.pool, params({ priority: 1.5 }))).rejects.toThrow(TypeError);
  });

  it("refuses input that cannot be stored, before touching the database", async () => {
    await expect(startRun(db.pool, params({ input: { cb: () => 1 } }))).rejects.toThrow(/\$\.cb/);
  });
});

describe("getRun", () => {
  it("returns null for an unknown or malformed id", async () => {
    expect(await getRun(db.pool, "0190d1a2-0000-7000-8000-000000000000")).toBeNull();
    expect(await getRun(db.pool, "not-a-uuid")).toBeNull();
  });
});
