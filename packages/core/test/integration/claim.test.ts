import { useTestDatabase } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { beforeAll, describe, expect, it } from "vitest";
import { claimRuns, decode, ensureTenant, getRun, startRun, type ClaimParams } from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 12 });

let tenantId: string;
beforeAll(async () => {
  tenantId = await ensureTenant(db.pool, "claim-tests");
});

const WORKFLOWS = [{ name: "wf", version: "1" }];

async function start(queue: string, extra: { priority?: number; name?: string; version?: string } = {}) {
  const { id } = await startRun(db.pool, {
    tenantId,
    namespace: "default",
    queue,
    workflowName: extra.name ?? "wf",
    workflowVersion: extra.version ?? "1",
    input: { queue },
    ...(extra.priority === undefined ? {} : { priority: extra.priority }),
  });
  return id;
}

const claim = (queue: string, overrides: Partial<ClaimParams> = {}) =>
  claimRuns(db.pool, { queue, limit: 10, workerId: randomUUID(), leaseMs: 30_000, workflows: WORKFLOWS, ...overrides });

describe("claimRuns", () => {
  it("takes a pending run, gives it a lease and raises its fencing token", async () => {
    const id = await start("q-basic");
    const workerId = randomUUID();
    const [claimed, ...rest] = await claim("q-basic", { workerId, leaseMs: 60_000 });

    expect(rest).toEqual([]);
    expect(claimed).toMatchObject({ id, workflowName: "wf", workflowVersion: "1", fencingToken: 1n, claims: 1 });
    expect(decode(claimed?.encodedInput)).toEqual({ queue: "q-basic" });

    const run = await getRun(db.pool, id);
    expect(run).toMatchObject({ status: "running", leaseOwner: workerId, fencingToken: 1n, claims: 1 });
    expect(run?.startedAt).toBeInstanceOf(Date);

    const lease = await db.pool.query<{ seconds: number }>(
      "select extract(epoch from lease_expires_at - now())::float8 as seconds from tenaz.runs where id = $1",
      [id],
    );
    expect(lease.rows[0]?.seconds).toBeGreaterThan(55);
    expect(lease.rows[0]?.seconds).toBeLessThanOrEqual(60);

    const history = await db.pool.query("select type, fencing_token, worker_id from tenaz.history where run_id = $1 order by id", [id]);
    expect(history.rows).toEqual([
      { type: "run_created", fencing_token: null, worker_id: null },
      { type: "run_claimed", fencing_token: "1", worker_id: workerId },
    ]);
  });

  it("skips other queues, unregistered versions, runs not yet due and runs already leased", async () => {
    await start("q-other");
    await start("q-skip", { version: "2" });
    await start("q-skip", { name: "unknown" });
    const later = await start("q-skip");
    await db.pool.query("update tenaz.runs set status = 'sleeping', available_at = now() + interval '1 hour' where id = $1", [later]);
    const waitingForever = await start("q-skip");
    await db.pool.query("update tenaz.runs set status = 'waiting', available_at = null where id = $1", [waitingForever]);
    const leased = await start("q-skip");
    await claim("q-skip", { limit: 1 });

    expect(await claim("q-skip")).toEqual([]);
    expect((await getRun(db.pool, leased))?.claims).toBe(1);
  });

  it("claims sleeping and waiting runs once their time has come", async () => {
    const sleeping = await start("q-due");
    const waiting = await start("q-due");
    await db.pool.query(
      "update tenaz.runs set status = case when id = $1 then 'sleeping' else 'waiting' end, available_at = now() - interval '1 second' where id in ($1, $2)",
      [sleeping, waiting],
    );
    const ids = (await claim("q-due")).map((r) => r.id).sort();
    expect(ids).toEqual([sleeping, waiting].sort());
  });

  it("claims higher priority first, then the longest waiting", async () => {
    const low = await start("q-order", { priority: 0 });
    const high = await start("q-order", { priority: 10 });
    const lowLater = await start("q-order", { priority: 0 });
    const order = [];
    for (let i = 0; i < 3; i++) order.push((await claim("q-order", { limit: 1 }))[0]?.id);
    expect(order).toEqual([high, low, lowLater]);
  });

  it("respects the limit", async () => {
    for (let i = 0; i < 5; i++) await start("q-limit");
    expect(await claim("q-limit", { limit: 3 })).toHaveLength(3);
    expect(await claim("q-limit", { limit: 3 })).toHaveLength(2);
  });

  it("raises the token again on the next claim", async () => {
    const id = await start("q-reclaim");
    await claim("q-reclaim");
    await db.pool.query(
      "update tenaz.runs set status = 'pending', lease_owner = null, lease_expires_at = null where id = $1",
      [id],
    );
    const [again] = await claim("q-reclaim");
    expect(again).toMatchObject({ id, fencingToken: 2n, claims: 2 });
  });

  it("returns nothing without touching the database when no workflows are registered", async () => {
    await start("q-none");
    expect(await claim("q-none", { workflows: [] })).toEqual([]);
  });

  it("rejects a bad limit or lease", async () => {
    await expect(claim("q-bad", { limit: 0 })).rejects.toThrow(TypeError);
    await expect(claim("q-bad", { leaseMs: 0 })).rejects.toThrow(TypeError);
  });

  it("never gives the same run to two workers at once", async () => {
    const total = 300;
    const queue = "q-race";
    const values = Array.from({ length: total }, (_, i) => `($1, 'default', '${queue}', 'wf', '1', '${i}')`).join(",");
    await db.pool.query(
      `insert into tenaz.runs (tenant_id, namespace, queue, workflow_name, workflow_version, input) values ${values}`,
      [tenantId],
    );

    const workers = Array.from({ length: 8 }, () => randomUUID());
    const seen = await Promise.all(
      workers.map(async (workerId, w) => {
        const mine: string[] = [];
        for (let round = 0; ; round++) {
          const batch = await claim(queue, { workerId, limit: 1 + ((w + round) % 7) });
          if (batch.length === 0) break;
          mine.push(...batch.map((r) => r.id));
        }
        return mine;
      }),
    );

    const all = seen.flat();
    expect(all).toHaveLength(total);
    expect(new Set(all).size).toBe(total);

    const { rows } = await db.pool.query<{ claims: number; n: string }>(
      "select claims, count(*) as n from tenaz.runs where queue = $1 group by claims",
      [queue],
    );
    expect(rows).toEqual([{ claims: 1, n: String(total) }]);
  });
});
