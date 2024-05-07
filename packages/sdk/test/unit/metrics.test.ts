import { describe, expect, it } from "vitest";
import { MetricsRegistry } from "../../src/metrics.ts";

describe("MetricsRegistry", () => {
  it("renders counters with labels in the Prometheus text format", () => {
    const registry = new MetricsRegistry();
    const finished = registry.counter("tenaz_runs_finished_total", "Runs that ended, by outcome.", ["outcome"]);
    finished.inc({ outcome: "succeeded" });
    finished.inc({ outcome: "succeeded" }, 2);
    finished.inc({ outcome: "failed" });
    expect(registry.render()).toBe(
      [
        "# HELP tenaz_runs_finished_total Runs that ended, by outcome.",
        "# TYPE tenaz_runs_finished_total counter",
        'tenaz_runs_finished_total{outcome="succeeded"} 3',
        'tenaz_runs_finished_total{outcome="failed"} 1',
        "",
      ].join("\n"),
    );
  });

  it("renders histograms with cumulative buckets, sum and count", () => {
    const registry = new MetricsRegistry();
    const duration = registry.histogram("tenaz_claim_latency_seconds", "Time to claim.", [0.01, 0.1, 1]);
    duration.observe(0.005);
    duration.observe(0.05);
    duration.observe(5);
    expect(registry.render().split("\n")).toEqual([
      "# HELP tenaz_claim_latency_seconds Time to claim.",
      "# TYPE tenaz_claim_latency_seconds histogram",
      'tenaz_claim_latency_seconds_bucket{le="0.01"} 1',
      'tenaz_claim_latency_seconds_bucket{le="0.1"} 2',
      'tenaz_claim_latency_seconds_bucket{le="1"} 2',
      'tenaz_claim_latency_seconds_bucket{le="+Inf"} 3',
      "tenaz_claim_latency_seconds_sum 5.055",
      "tenaz_claim_latency_seconds_count 3",
      "",
    ]);
  });

  it("escapes label values and refuses unknown labels", () => {
    const registry = new MetricsRegistry();
    const counter = registry.counter("x_total", "x", ["queue"]);
    counter.inc({ queue: 'a"b\\c\nd' });
    expect(registry.render()).toContain('x_total{queue="a\\"b\\\\c\\nd"} 1');
    expect(() => counter.inc({ other: "1" } as never)).toThrow(/label/);
  });

  it("refuses the same metric name twice", () => {
    const registry = new MetricsRegistry();
    registry.counter("dup_total", "x");
    expect(() => registry.counter("dup_total", "y")).toThrow(/dup_total/);
  });
});
