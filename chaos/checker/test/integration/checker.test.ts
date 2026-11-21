import {
  CHAOS_SCHEMA_SQL,
  createWorkloads,
  startRecordingMock,
  type RecordingMock,
  type SignalInput,
  type SleepyInput,
  type TransferInput,
} from "@tenaz/chaos-workloads";
import { Tenaz, silentLogger, type Workflow } from "@tenaz/sdk";
import { withDatabase, type TestDatabase } from "@tenaz/testkit";
import { describe, expect, it } from "vitest";
import { checkInvariants } from "../../src/index.ts";

/** Runs `count` linear workloads to completion with one in-process worker. */
async function cleanHistory(database: TestDatabase, mock: RecordingMock, count: number): Promise<string[]> {
  const tenaz = new Tenaz({ pool: database.pool, tenant: "chaos", logger: silentLogger });
  const { workflows } = createWorkloads({ mockUrl: mock.url });
  const linear = workflows[0]!;
  const worker = tenaz.worker({ queue: "chaos", workflows, pollMs: 50 });
  void worker.run();
  try {
    const handles = await Promise.all(
      Array.from({ length: count }, (_, i) => tenaz.start(linear, { steps: 3 + (i % 3), seed: i }, { queue: "chaos" })),
    );
    await Promise.all(handles.map((h) => h.result({ timeoutMs: 20_000 })));
    return handles.map((h) => h.id);
  } finally {
    await tenaz.close();
  }
}

async function scenario(fn: (database: TestDatabase, mock: RecordingMock) => Promise<void>): Promise<void> {
  const mock = await startRecordingMock();
  try {
    await withDatabase((database) => fn(database, mock));
  } finally {
    await mock.close();
  }
}

describe("checkInvariants", () => {
  it("passes an undisturbed history and counts what happened", async () => {
    await scenario(async (database, mock) => {
      await cleanHistory(database, mock, 6);
      const report = await checkInvariants({ db: database.pool, deliveries: mock.deliveries, applied: mock.applied });
      expect(report.violations).toEqual([]);
      expect(report.ok).toBe(true);
      expect(report.stats).toMatchObject({ runs: 6, byStatus: { succeeded: 6 }, claims: 6, recoveries: 0, leaseLost: 0 });
      expect(report.stats.checkpoints).toBe(3 + 4 + 5 + 3 + 4 + 5);
      expect(report.stats.deliveries).toBe(report.stats.checkpoints);
    });
  });

  it("I1: flags a run that never finished", async () => {
    await scenario(async (database, mock) => {
      const [id] = await cleanHistory(database, mock, 1);
      await database.pool.query("update tenaz.runs set status = 'pending', finished_at = null where id = $1", [id]);
      const report = await checkInvariants({ db: database.pool, deliveries: mock.deliveries, applied: mock.applied });
      expect(report.ok).toBe(false);
      expect(report.violations).toContainEqual(expect.objectContaining({ invariant: "I1", runId: id }));
    });
  });

  it("I1: flags a run that was accepted but is missing from the database", async () => {
    await scenario(async (database, mock) => {
      const ids = await cleanHistory(database, mock, 2);
      await database.pool.query("delete from tenaz.history where run_id = $1", [ids[0]]);
      await database.pool.query("delete from tenaz.runs where id = $1", [ids[0]]);
      const report = await checkInvariants({ db: database.pool, deliveries: [], applied: new Map(), acceptedRunIds: ids });
      expect(report.violations).toContainEqual({
        invariant: "I1",
        runId: ids[0],
        detail: "the run was accepted but is missing from the database",
      });
      expect(report.stats.accepted).toBe(2);
    });
  });

  it("I2: flags a checkpoint that was written twice", async () => {
    await scenario(async (database, mock) => {
      const [id] = await cleanHistory(database, mock, 1);
      await database.pool.query(
        `insert into tenaz.history (tenant_id, run_id, type, seq, fencing_token)
         select tenant_id, run_id, type, seq, fencing_token from tenaz.history where run_id = $1 and type = 'step_completed' and seq = 2`,
        [id],
      );
      const report = await checkInvariants({ db: database.pool, deliveries: mock.deliveries, applied: mock.applied });
      expect(report.violations).toContainEqual(expect.objectContaining({ invariant: "I2", runId: id }));
    });
  });

  it("I3: flags a checkpoint written with a token older than the latest claim", async () => {
    await scenario(async (database, mock) => {
      const [id] = await cleanHistory(database, mock, 1);
      await database.pool.query("update tenaz.history set fencing_token = 2 where run_id = $1 and type = 'run_claimed'", [id]);
      const report = await checkInvariants({ db: database.pool, deliveries: mock.deliveries, applied: mock.applied });
      expect(report.violations).toContainEqual(expect.objectContaining({ invariant: "I3", runId: id }));
    });
  });

  it("I4: flags a run whose output differs from an undisturbed execution", async () => {
    await scenario(async (database, mock) => {
      const [id] = await cleanHistory(database, mock, 1);
      await database.pool.query(`update tenaz.runs set output = '{"total": -1}' where id = $1`, [id]);
      const report = await checkInvariants({ db: database.pool, deliveries: mock.deliveries, applied: mock.applied });
      expect(report.violations).toContainEqual(expect.objectContaining({ invariant: "I4", runId: id }));
    });
  });

  it("I5: checks that transfers keep the total balance and apply exactly once", async () => {
    await scenario(async (database, mock) => {
      await database.pool.query(CHAOS_SCHEMA_SQL);
      const tenaz = new Tenaz({ pool: database.pool, tenant: "chaos", logger: silentLogger });
      const { workflows } = createWorkloads({ mockUrl: mock.url });
      const transfer = workflows.find((w) => w.name === "chaos.transfer") as Workflow<TransferInput, unknown>;
      void tenaz.worker({ queue: "chaos", workflows, pollMs: 50 }).run();
      const handles = await Promise.all(
        [
          { from: 1, to: 2, amount: 10 },
          { from: 2, to: 3, amount: 25 },
          { from: 3, to: 1, amount: 7 },
        ].map((input) => tenaz.start(transfer, input, { queue: "chaos" })),
      );
      await Promise.all(handles.map((h) => h.result({ timeoutMs: 20_000 })));
      await tenaz.close();

      const clean = await checkInvariants({ db: database.pool, deliveries: [], applied: new Map() });
      expect(clean.violations).toEqual([]);
      expect(clean.stats.transfers).toBe(3);

      await database.pool.query("update chaos.accounts set balance = balance + 1 where id = 4");
      await database.pool.query("insert into chaos.transfer_log (run_id, amount) values ($1, 10)", [handles[0]!.id]);
      const report = await checkInvariants({ db: database.pool, deliveries: [], applied: new Map() });
      const i5 = report.violations.filter((v) => v.invariant === "I5").map((v) => v.detail);
      expect(i5).toEqual([expect.stringContaining("total balance"), expect.stringContaining("applied 2 times")]);
    });
  });

  it("I9: flags a sleep that completed before its wake time", async () => {
    await scenario(async (database, mock) => {
      const tenaz = new Tenaz({ pool: database.pool, tenant: "chaos", logger: silentLogger });
      const { workflows } = createWorkloads({ mockUrl: mock.url });
      const sleepy = workflows.find((w) => w.name === "chaos.sleepy") as Workflow<SleepyInput, unknown>;
      void tenaz.worker({ queue: "chaos", workflows, pollMs: 50 }).run();
      const run = await tenaz.start(sleepy, { value: 5, napMs: 150 }, { queue: "chaos" });
      await run.result({ timeoutMs: 20_000 });
      await tenaz.close();

      expect((await checkInvariants({ db: database.pool, deliveries: [], applied: new Map() })).violations).toEqual([]);
      await database.pool.query("update tenaz.steps set completed_at = wake_at - interval '10 ms' where run_id = $1 and kind = 'sleep'", [run.id]);
      const report = await checkInvariants({ db: database.pool, deliveries: [], applied: new Map() });
      expect(report.violations).toEqual([expect.objectContaining({ invariant: "I9", runId: run.id })]);
    });
  });

  it("I7: checks that each signal is consumed once, by a wait that saved its payload", async () => {
    await scenario(async (database, mock) => {
      const tenaz = new Tenaz({ pool: database.pool, tenant: "chaos", logger: silentLogger });
      const { workflows } = createWorkloads({ mockUrl: mock.url });
      const signalled = workflows.find((w) => w.name === "chaos.signal") as Workflow<SignalInput, unknown>;
      void tenaz.worker({ queue: "chaos", workflows, pollMs: 50 }).run();
      const run = await tenaz.start(signalled, { value: 9 }, { queue: "chaos" });
      await tenaz.signal(run.id, "go", { value: 9 }, { dedupKey: "go" });
      await run.result({ timeoutMs: 20_000 });
      await tenaz.close();

      expect((await checkInvariants({ db: database.pool, deliveries: [], applied: new Map() })).violations).toEqual([]);
      await database.pool.query(
        "insert into tenaz.signals (run_id, name, payload, consumed_by_seq) values ($1, 'go', '{\"value\": 9}', 1)",
        [run.id],
      );
      const report = await checkInvariants({ db: database.pool, deliveries: [], applied: new Map() });
      const details = report.violations.filter((v) => v.invariant === "I7").map((v) => v.detail);
      expect(details).toEqual([expect.stringContaining("2 signals")]);
    });
  });

  it("I10: checks that retries waited at least the shortest backoff", async () => {
    const mock = await startRecordingMock({ failFirst: () => 2 });
    try {
      await withDatabase(async (database) => {
        const [id] = await cleanHistory(database, mock, 1);
        const report = await checkInvariants({ db: database.pool, deliveries: mock.deliveries, applied: mock.applied });
        expect(report.violations).toEqual([]);
        expect(mock.deliveries.filter((d) => d.failed).length).toBeGreaterThan(0);

        await database.pool.query(
          "update tenaz.step_attempts a set failed_at = s.completed_at - interval '1 millisecond' from tenaz.steps s where s.run_id = a.run_id and s.seq = a.seq and a.run_id = $1 and a.attempt = 2",
          [id],
        );
        const tampered = await checkInvariants({ db: database.pool, deliveries: mock.deliveries, applied: mock.applied });
        expect(tampered.violations.some((v) => v.invariant === "I10" && v.runId === id)).toBe(true);
      });
    } finally {
      await mock.close();
    }
  });

  it("I6: flags a saved step whose effect never reached the service, or saved a different value", async () => {
    await scenario(async (database, mock) => {
      const [id] = await cleanHistory(database, mock, 1);
      const deliveries = mock.deliveries.filter((d) => d.key !== `${id}:1`);
      const applied = new Map(mock.applied);
      applied.delete(`${id}:1`);
      applied.set(`${id}:2`, -5);
      const report = await checkInvariants({ db: database.pool, deliveries, applied });
      const i6 = report.violations.filter((v) => v.invariant === "I6");
      expect(i6.map((v) => v.detail)).toEqual([
        expect.stringContaining(`${id}:1 was never delivered`),
        expect.stringContaining(`${id}:2`),
      ]);
    });
  });
});
