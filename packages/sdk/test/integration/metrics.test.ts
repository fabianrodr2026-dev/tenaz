import { queueHealth } from "@tenaz/core";
import { useTestDatabase } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { defineWorkflow, silentLogger, Tenaz } from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 12 });

let tenaz: Tenaz;
beforeAll(() => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "metrics-tests", logger: silentLogger });
});
afterAll(async () => {
  await tenaz.close();
});

/** The value of one sample line, e.g. value(text, 'tenaz_runs_finished_total{outcome="succeeded"}'). */
function value(text: string, sample: string): number | undefined {
  const line = text.split("\n").find((l) => l.startsWith(`${sample} `));
  return line === undefined ? undefined : Number(line.slice(sample.length + 1));
}

describe("metrics", () => {
  it("count what workers did and show the queues' health", async () => {
    const queue = `q-${randomUUID()}`;
    const ok = defineWorkflow({ name: "m.ok", version: "1" }, async (ctx) => ctx.step("s", () => 1));
    const bad = defineWorkflow({ name: "m.bad", version: "1" }, async (ctx) =>
      ctx.step("s", () => {
        throw new Error("no");
      }),
    );
    const backlogQueue = `q-${randomUUID()}`;
    await tenaz.start(ok, null, { queue: backlogQueue });
    await tenaz.start(ok, null, { queue: backlogQueue });

    void tenaz.worker({ queue, workflows: [ok, bad], pollMs: 50 }).run();
    const runs = await Promise.all([tenaz.start(ok, null, { queue }), tenaz.start(ok, null, { queue }), tenaz.start(bad, null, { queue })]);
    await Promise.all(runs.map((r) => r.result({ timeoutMs: 10_000 }).catch(() => undefined)));

    const text = await tenaz.metrics();
    expect(value(text, 'tenaz_runs_finished_total{outcome="succeeded"}')).toBe(2);
    expect(value(text, 'tenaz_runs_finished_total{outcome="failed"}')).toBe(1);
    expect(value(text, "tenaz_run_duration_seconds_count")).toBe(3);
    expect(value(text, "tenaz_claim_latency_seconds_count")).toBeGreaterThan(0);
    expect(value(text, `tenaz_queue_depth{queue="${backlogQueue}",status="pending"}`)).toBe(2);
    expect(value(text, `tenaz_queue_oldest_pending_seconds{queue="${backlogQueue}"}`)).toBeGreaterThanOrEqual(0);
    expect(value(text, 'tenaz_dead_tuples{table="runs"}')).toBeGreaterThanOrEqual(0);
    expect(value(text, "tenaz_oldest_transaction_seconds")).toBeGreaterThanOrEqual(0);
    expect(text).toContain("# TYPE tenaz_lease_lost_total counter");
  });

  it("queueHealth reports depth, the oldest claimable run, dead rows and the oldest transaction", async () => {
    const queue = `q-${randomUUID()}`;
    const wf = defineWorkflow({ name: "m.idle", version: "1" }, () => 1);
    await tenaz.start(wf, null, { queue });
    const health = await queueHealth(db.pool);
    expect(health.depth).toContainEqual({ queue, status: "pending", count: 1 });
    expect(health.oldestPending.find((q) => q.queue === queue)?.seconds).toBeGreaterThanOrEqual(0);
    expect(health.tables.map((t) => t.table)).toEqual(expect.arrayContaining(["runs", "steps", "history"]));
    expect(health.oldestTransactionSeconds).toBeGreaterThanOrEqual(0);
  });
});
