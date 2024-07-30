import type {} from "@tenaz/testkit";
import { describe, expect, inject, it } from "vitest";
import { planFaults, runChaos } from "../../src/index.ts";

describe("planFaults", () => {
  it("draws the same schedule from the same seed", () => {
    const options = { durationMs: 10_000, workers: 3, leaseMs: 1_000, kinds: ["kill", "pause", "restart-postgres"] as const };
    expect(planFaults(5, options)).toEqual(planFaults(5, options));
    expect(planFaults(5, options)).not.toEqual(planFaults(6, options));
  });

  it("keeps faults inside the run, in time order, and pauses longer than the lease", () => {
    const plan = planFaults(11, { durationMs: 20_000, workers: 4, leaseMs: 800, kinds: ["kill", "pause"] });
    expect(plan.length).toBeGreaterThan(3);
    expect(plan.map((f) => f.atMs)).toEqual([...plan.map((f) => f.atMs)].sort((a, b) => a - b));
    for (const fault of plan) {
      expect(fault.atMs).toBeGreaterThan(0);
      expect(fault.atMs).toBeLessThan(20_000);
      expect(["kill", "pause"]).toContain(fault.kind);
      if (fault.kind === "pause") expect(fault.durationMs).toBeGreaterThan(800);
    }
  });
});

describe("runChaos", () => {
  it("keeps every invariant while workers are killed and paused past their lease", { timeout: 120_000 }, async () => {
    const report = await runChaos({
      seed: 20231112,
      workers: 3,
      runs: 40,
      durationMs: 8_000,
      faults: ["kill", "pause"],
      adminUrl: inject("tenazAdminUrl"),
    });

    expect(report.check.violations).toEqual([]);
    expect(report.settled).toBe(true);
    expect(report.check.ok).toBe(true);
    // Parents start children, so there are more runs than the 40 the harness started.
    // Every run ends as its workload expects (the checker requires cancelled runs to be cancelled).
    expect(Object.keys(report.check.stats.byStatus).filter((s) => s !== "succeeded" && s !== "cancelled")).toEqual([]);
    expect(report.check.stats.runs).toBeGreaterThanOrEqual(40);
    expect(report.faults.filter((f) => f.kind === "kill").length).toBeGreaterThan(0);
    expect(report.faults.filter((f) => f.kind === "pause").length).toBeGreaterThan(0);
    expect(report.check.stats.claims).toBeGreaterThan(40);
    expect(report.check.stats.accepted).toBe(40);
    expect(report.check.stats.transfers).toBeGreaterThan(0);
    expect(report.unexpectedExits).toEqual([]);
  });

  it("runs a soak without faults and ends with no stuck runs", { timeout: 120_000 }, async () => {
    const report = await runChaos({ seed: 3, workers: 2, runs: 30, durationMs: 3_000, faults: [], adminUrl: inject("tenazAdminUrl") });
    expect(report.faults).toEqual([]);
    expect(report.settled).toBe(true);
    expect(report.check.violations).toEqual([]);
    expect(report.health.depth.filter((d) => d.status !== "sleeping")).toEqual([]);
    expect(report.health.tables.map((t) => t.table)).toContain("runs");
  });

  it("survives a PostgreSQL restart on its own server", { timeout: 180_000 }, async () => {
    const report = await runChaos({
      seed: 7,
      workers: 2,
      runs: 20,
      durationMs: 8_000,
      faults: ["restart-postgres"],
    });
    expect(report.check.violations).toEqual([]);
    expect(report.settled).toBe(true);
    expect(report.faults.filter((f) => f.kind === "restart-postgres" && !f.skipped).length).toBeGreaterThan(0);
    expect(report.check.stats.accepted).toBe(20);
    // Every run ends as its workload expects (the checker requires cancelled runs to be cancelled).
    expect(Object.keys(report.check.stats.byStatus).filter((s) => s !== "succeeded" && s !== "cancelled")).toEqual([]);
    expect(report.unexpectedExits).toEqual([]);
  });
});
