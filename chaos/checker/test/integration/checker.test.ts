import { createWorkloads, startRecordingMock, type RecordingMock } from "@tenaz/chaos-workloads";
import { Tenaz, silentLogger } from "@tenaz/sdk";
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
