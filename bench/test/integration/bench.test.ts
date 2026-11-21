import type {} from "@tenaz/testkit";
import { describe, expect, inject, it } from "vitest";
import { runBench } from "../../src/bench.ts";

describe("runBench", () => {
  it("runs every run to the end and reports throughput and latency", { timeout: 120_000 }, async () => {
    const report = await runBench({ runs: 120, workers: 2, concurrency: 8, steps: 3, adminUrl: inject("tenazAdminUrl") });
    expect(report.completed).toBe(120);
    expect(report.failed).toBe(0);
    expect(report.runsPerSecond).toBeGreaterThan(0);
    expect(report.stepsPerSecond).toBeCloseTo(report.runsPerSecond * 4, 5);
    expect(report.latencyMs.p50).toBeGreaterThan(0);
    expect(report.latencyMs.p50).toBeLessThanOrEqual(report.latencyMs.p95);
    expect(report.latencyMs.p95).toBeLessThanOrEqual(report.latencyMs.p99);
    expect(report.claimLatencyMs.mean).toBeGreaterThan(0);
    expect(report.settings).toMatchObject({ runs: 120, workers: 2, concurrency: 8, steps: 3 });
  });

  it("refuses settings that make no sense", async () => {
    await expect(runBench({ runs: 0, adminUrl: inject("tenazAdminUrl") })).rejects.toThrow(/runs/);
  });
});
