import type { QueueHealth } from "@tenaz/core";

type Labels = Record<string, string>;

/** Counters and histograms rendered in the Prometheus text format (design 6.4), with no dependencies. */
export class MetricsRegistry {
  readonly #metrics: { render(): string[] }[] = [];
  readonly #names = new Set<string>();

  counter<L extends string = never>(name: string, help: string, labelNames: readonly L[] = []): Counter<L> {
    return this.#add(new Counter<L>(name, help, labelNames));
  }

  histogram<L extends string = never>(name: string, help: string, buckets: readonly number[], labelNames: readonly L[] = []): Histogram<L> {
    return this.#add(new Histogram<L>(name, help, buckets, labelNames));
  }

  render(): string {
    return this.#metrics.flatMap((m) => m.render()).map((line) => `${line}\n`).join("");
  }

  #add<M extends { readonly name: string; render(): string[] }>(metric: M): M {
    if (this.#names.has(metric.name)) throw new Error(`Metric ${metric.name} is registered twice`);
    this.#names.add(metric.name);
    this.#metrics.push(metric);
    return metric;
  }
}

export class Counter<L extends string = never> {
  readonly name: string;
  readonly #help: string;
  readonly #labelNames: readonly L[];
  readonly #values = new Map<string, { labels: Labels; value: number }>();

  constructor(name: string, help: string, labelNames: readonly L[]) {
    this.name = name;
    this.#help = help;
    this.#labelNames = labelNames;
  }

  inc(labels: Partial<Record<L, string>> = {}, by = 1): void {
    const key = labelKey(this.#labelNames, labels, this.name);
    const entry = this.#values.get(key);
    if (entry) entry.value += by;
    else this.#values.set(key, { labels: labels as Labels, value: by });
  }

  render(): string[] {
    return [
      `# HELP ${this.name} ${this.#help}`,
      `# TYPE ${this.name} counter`,
      ...[...this.#values.values()].map((e) => `${this.name}${formatLabels(e.labels)} ${formatNumber(e.value)}`),
    ];
  }
}

export class Histogram<L extends string = never> {
  readonly name: string;
  readonly #help: string;
  readonly #buckets: readonly number[];
  readonly #labelNames: readonly L[];
  readonly #series = new Map<string, { labels: Labels; counts: number[]; sum: number; count: number }>();

  constructor(name: string, help: string, buckets: readonly number[], labelNames: readonly L[]) {
    this.name = name;
    this.#help = help;
    this.#buckets = [...buckets].sort((a, b) => a - b);
    this.#labelNames = labelNames;
  }

  observe(value: number, labels: Partial<Record<L, string>> = {}): void {
    const key = labelKey(this.#labelNames, labels, this.name);
    let series = this.#series.get(key);
    if (!series) {
      series = { labels: labels as Labels, counts: this.#buckets.map(() => 0), sum: 0, count: 0 };
      this.#series.set(key, series);
    }
    this.#buckets.forEach((bound, i) => {
      if (value <= bound) series.counts[i]! += 1;
    });
    series.sum += value;
    series.count += 1;
  }

  render(): string[] {
    const lines = [`# HELP ${this.name} ${this.#help}`, `# TYPE ${this.name} histogram`];
    for (const series of this.#series.values()) {
      this.#buckets.forEach((bound, i) => {
        lines.push(`${this.name}_bucket${formatLabels({ ...series.labels, le: formatNumber(bound) })} ${series.counts[i] ?? 0}`);
      });
      lines.push(`${this.name}_bucket${formatLabels({ ...series.labels, le: "+Inf" })} ${series.count}`);
      lines.push(`${this.name}_sum${formatLabels(series.labels)} ${formatNumber(series.sum)}`);
      lines.push(`${this.name}_count${formatLabels(series.labels)} ${series.count}`);
    }
    return lines;
  }
}

const SECONDS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300];

/** The metrics a Tenaz client and its workers keep (design 6.4). The queue gauges come from the database. */
export class TenazMetrics {
  readonly registry = new MetricsRegistry();
  readonly runsStarted = this.registry.counter("tenaz_runs_started_total", "Runs started through this client (not repeats of an idempotency key).");
  readonly runsFinished = this.registry.counter("tenaz_runs_finished_total", "Executions a worker ended, by outcome.", ["outcome"]);
  readonly runDuration = this.registry.histogram("tenaz_run_duration_seconds", "Time a worker spent on one execution of a run.", SECONDS);
  readonly claimLatency = this.registry.histogram("tenaz_claim_latency_seconds", "Time one claim query took.", SECONDS);
  readonly leaseLost = this.registry.counter("tenaz_lease_lost_total", "Executions stopped because another worker took the run over.");
  readonly recoveries = this.registry.counter("tenaz_recoveries_total", "Runs the reaper recovered after their lease expired.");
  readonly heartbeatFailures = this.registry.counter("tenaz_heartbeat_failures_total", "Heartbeats that could not reach the database.");

  /** The counters and histograms, then the queue gauges from `health`. */
  render(health?: QueueHealth): string {
    return this.registry.render() + (health ? renderHealth(health) : "");
  }
}

/** Queue depth, oldest claimable run, dead rows and the oldest transaction as Prometheus gauges. */
export function renderHealth(health: QueueHealth): string {
  const lines = [
    "# HELP tenaz_queue_depth Unfinished runs, by queue and status.",
    "# TYPE tenaz_queue_depth gauge",
    ...health.depth.map((d) => `tenaz_queue_depth${formatLabels({ queue: d.queue, status: d.status })} ${d.count}`),
    "# HELP tenaz_queue_oldest_pending_seconds How long the oldest claimable run of a queue has waited for a worker.",
    "# TYPE tenaz_queue_oldest_pending_seconds gauge",
    ...health.oldestPending.map((q) => `tenaz_queue_oldest_pending_seconds${formatLabels({ queue: q.queue })} ${formatNumber(q.seconds)}`),
    "# HELP tenaz_dead_tuples Dead rows in a tenaz table; they pile up when cleanup is blocked.",
    "# TYPE tenaz_dead_tuples gauge",
    ...health.tables.map((t) => `tenaz_dead_tuples${formatLabels({ table: t.table })} ${t.dead}`),
    "# HELP tenaz_live_tuples Live rows in a tenaz table.",
    "# TYPE tenaz_live_tuples gauge",
    ...health.tables.map((t) => `tenaz_live_tuples${formatLabels({ table: t.table })} ${t.live}`),
    "# HELP tenaz_oldest_transaction_seconds Age of the oldest open transaction in the database.",
    "# TYPE tenaz_oldest_transaction_seconds gauge",
    `tenaz_oldest_transaction_seconds ${formatNumber(health.oldestTransactionSeconds)}`,
  ];
  return lines.map((line) => `${line}\n`).join("");
}

function labelKey(labelNames: readonly string[], labels: Labels | Partial<Record<string, string>>, metric: string): string {
  for (const name of Object.keys(labels)) {
    if (!labelNames.includes(name)) throw new Error(`Metric ${metric} has no label "${name}"`);
  }
  return labelNames.map((name) => `${name}=${labels[name] ?? ""}`).join(",");
}

function formatLabels(labels: Labels): string {
  const entries = Object.entries(labels);
  if (entries.length === 0) return "";
  return `{${entries.map(([k, v]) => `${k}="${v.replace(/\\/g, "\\\\").replace(/"/g, '\\"').replace(/\n/g, "\\n")}"`).join(",")}}`;
}

function formatNumber(value: number): string {
  if (Number.isInteger(value)) return String(value);
  return String(Number(value.toPrecision(15)));
}
