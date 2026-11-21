import { claimRuns, ensureTenant, getRun, loadSteps, reapExpiredLeases, startRun, type Queryable } from "@tenaz/core";
import { useTestDatabase, waitFor } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { defineWorkflow, executeRun, RunFailedError, silentLogger, Tenaz, WorkflowRegistry, type Workflow } from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 12 });

let tenaz: Tenaz;
beforeAll(async () => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "tx-tests", logger: silentLogger });
  await db.pool.query("create table accounts (id int primary key, balance bigint not null)");
  await db.pool.query("create table ledger (id serial primary key, note text not null)");
});
afterAll(async () => {
  await tenaz.close();
});

function work(workflows: Workflow<never, unknown>[]): string {
  const queue = `q-${randomUUID()}`;
  void tenaz.worker({ queue, workflows, pollMs: 50 }).run();
  return queue;
}

const balances = async (ids: number[]) =>
  (await db.pool.query<{ id: number; balance: string }>("select id, balance from accounts where id = any($1) order by id", [ids])).rows.map(
    (r) => Number(r.balance),
  );

describe("ctx.tx", () => {
  it("commits the step's SQL and its checkpoint together", async () => {
    await db.pool.query("insert into accounts values (1, 100), (2, 0)");
    const transfer = defineWorkflow({ name: "transfer", version: "1" }, async (ctx, input: { from: number; to: number; amount: number }) =>
      ctx.tx("move", async (sql) => {
        await sql.query("update accounts set balance = balance - $2 where id = $1", [input.from, input.amount]);
        await sql.query("update accounts set balance = balance + $2 where id = $1", [input.to, input.amount]);
        const { rows } = await sql.query<{ balance: string }>("select balance from accounts where id = $1", [input.to]);
        return { toBalance: Number(rows[0]?.balance) };
      }),
    );
    const run = await tenaz.start(transfer, { from: 1, to: 2, amount: 30 }, { queue: work([transfer]) });
    expect(await run.result({ timeoutMs: 10_000 })).toEqual({ toBalance: 30 });
    expect(await balances([1, 2])).toEqual([70, 30]);
    expect((await loadSteps(db.pool, run.id))[0]).toMatchObject({ name: "move", kind: "tx", status: "completed" });
  });

  it("rolls back the SQL of a failed attempt, so a retry applies it once", async () => {
    const note = `retry-${randomUUID()}`;
    const once = defineWorkflow({ name: "once", version: "1" }, async (ctx) =>
      ctx.tx("write", async (sql, { attempt }) => {
        await sql.query("insert into ledger (note) values ($1)", [note]);
        if (attempt === 1) throw new Error("fail after writing");
        return attempt;
      }, { retries: 2, backoff: { initial: 10 } }),
    );
    const run = await tenaz.start(once, null, { queue: work([once]) });
    expect(await run.result({ timeoutMs: 10_000 })).toBe(2);
    const { rows } = await db.pool.query("select count(*)::int as n from ledger where note = $1", [note]);
    expect(rows[0]).toEqual({ n: 1 });
  });

  it("fails the run and leaves no trace when the step's SQL fails for good", async () => {
    const note = `fail-${randomUUID()}`;
    const broken = defineWorkflow({ name: "broken-tx", version: "1" }, async (ctx) =>
      ctx.tx("write", async (sql) => {
        await sql.query("insert into ledger (note) values ($1)", [note]);
        await sql.query("insert into no_such_table values (1)");
      }),
    );
    const run = await tenaz.start(broken, null, { queue: work([broken]) });
    const error = (await run.result({ timeoutMs: 10_000 }).catch((e: unknown) => e)) as RunFailedError;
    expect(error).toBeInstanceOf(RunFailedError);
    expect(error.error.message).toContain("no_such_table");
    const { rows } = await db.pool.query("select count(*)::int as n from ledger where note = $1", [note]);
    expect(rows[0]).toEqual({ n: 0 });
  });

  it("refuses statements that would end the transaction early", async () => {
    const sneaky = defineWorkflow({ name: "sneaky", version: "1" }, async (ctx) => ctx.tx("commit-early", (sql) => sql.query("commit")));
    const run = await tenaz.start(sneaky, null, { queue: work([sneaky]) });
    const error = (await run.result({ timeoutMs: 10_000 }).catch((e: unknown) => e)) as RunFailedError;
    expect(error.error.message).toMatch(/transaction/i);
  });

  it("does not let the SQL handle be used after the step", async () => {
    let kept: Queryable | undefined;
    const leaky = defineWorkflow({ name: "leaky", version: "1" }, async (ctx) => {
      await ctx.tx("keep", (sql) => {
        kept = sql;
        return 1;
      });
      return ctx.step("reuse", async () => {
        try {
          await kept!.query("select 1");
          return "used";
        } catch (error) {
          return (error as Error).message;
        }
      });
    });
    const run = await tenaz.start(leaky, null, { queue: work([leaky]) });
    expect(await run.result({ timeoutMs: 10_000 })).toMatch(/over/);
  });

  it("returns the saved result on replay without running the SQL again", async () => {
    const tenantId = await ensureTenant(db.pool, "tx-tests");
    const note = `replay-${randomUUID()}`;
    const hold = Promise.withResolvers<void>();
    let txCalls = 0;
    const replayed = defineWorkflow({ name: "replayed-tx", version: "1" }, async (ctx) => {
      const id = await ctx.tx("insert", async (sql) => {
        txCalls++;
        const { rows } = await sql.query<{ id: number }>("insert into ledger (note) values ($1) returning id", [note]);
        return rows[0]!.id;
      });
      await ctx.step("hold", () => hold.promise);
      return id;
    });
    const queue = `q-${randomUUID()}`;
    await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "replayed-tx", workflowVersion: "1", input: null });
    const deps = { db: db.pool, workerId: randomUUID(), registry: new WorkflowRegistry([replayed]), logger: silentLogger };
    const [first] = await claimRuns(db.pool, { queue, limit: 1, workerId: deps.workerId, leaseMs: 30_000, workflows: [replayed] });
    const oldWorker = executeRun(first!, deps);
    await waitFor(async () => ((await loadSteps(db.pool, first!.id)).length === 1 ? true : undefined));

    await db.pool.query("update tenaz.runs set lease_expires_at = now() - interval '1 second' where id = $1", [first!.id]);
    await reapExpiredLeases(db.pool);
    hold.resolve();
    const [second] = await claimRuns(db.pool, { queue, limit: 1, workerId: randomUUID(), leaseMs: 30_000, workflows: [replayed] });
    expect(await executeRun(second!, deps)).toBe("succeeded");
    await oldWorker;

    expect(txCalls).toBe(1);
    const { rows } = await db.pool.query<{ id: number }>("select id from ledger where note = $1", [note]);
    expect(rows).toHaveLength(1);
    expect((await getRun(db.pool, first!.id))?.output).toBe(rows[0]?.id);
  });

  it("holds the run row while the transaction is open, so no other worker can take the run over", async () => {
    const tenantId = await ensureTenant(db.pool, "tx-tests");
    const inside = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const slow = defineWorkflow({ name: "slow-tx", version: "1" }, async (ctx) =>
      ctx.tx("slow", async (sql) => {
        await sql.query("select 1");
        inside.resolve();
        await release.promise;
        return "committed";
      }),
    );
    const queue = `q-${randomUUID()}`;
    await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "slow-tx", workflowVersion: "1", input: null });
    const deps = { db: db.pool, workerId: randomUUID(), registry: new WorkflowRegistry([slow]), logger: silentLogger };
    const [claimed] = await claimRuns(db.pool, { queue, limit: 1, workerId: deps.workerId, leaseMs: 30_000, workflows: [slow] });
    const running = executeRun(claimed!, deps);
    await inside.promise;

    // The lease has run out, but the reaper skips the locked row instead of taking the run.
    const expire = db.pool.query("update tenaz.runs set lease_expires_at = now() - interval '1 second' where id = $1", [claimed!.id]);
    await new Promise((resolve) => setTimeout(resolve, 100));
    expect((await reapExpiredLeases(db.pool)).map((r) => r.runId)).not.toContain(claimed!.id);

    release.resolve();
    expect(await running).toBe("succeeded");
    await expire;
    expect((await getRun(db.pool, claimed!.id))?.output).toBe("committed");
  });

  it("needs a pool that can hand out a connection", async () => {
    const tenantId = await ensureTenant(db.pool, "tx-tests");
    const plain: Queryable = { query: (text, values) => db.pool.query(text, values) };
    const needsPool = defineWorkflow({ name: "needs-pool", version: "1" }, async (ctx) => ctx.tx("x", () => 1));
    const queue = `q-${randomUUID()}`;
    await startRun(db.pool, { tenantId, namespace: "default", queue, workflowName: "needs-pool", workflowVersion: "1", input: null });
    const [claimed] = await claimRuns(db.pool, { queue, limit: 1, workerId: randomUUID(), leaseMs: 30_000, workflows: [needsPool] });
    const deps = { db: plain, workerId: randomUUID(), registry: new WorkflowRegistry([needsPool]), logger: silentLogger };
    expect(await executeRun(claimed!, deps)).toBe("failed");
    expect((await getRun(db.pool, claimed!.id))?.error?.message).toMatch(/pool/);
  });
});
