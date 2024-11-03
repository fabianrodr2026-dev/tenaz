// pnpm bench [--runs 1000] [--workers 4] [--concurrency 20] [--steps 3] [--min-throughput 50]
//            [--database-url postgres://...] [--report-dir bench/reports]
// Exits non-zero when fewer than --min-throughput runs per second complete, or any run fails.
import { mkdir, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { runBench } from "./bench.ts";

const { values } = parseArgs({
  options: {
    runs: { type: "string" },
    workers: { type: "string" },
    concurrency: { type: "string" },
    steps: { type: "string" },
    "min-throughput": { type: "string" },
    "database-url": { type: "string" },
    "report-dir": { type: "string" },
  },
});

const whole = (value: string | undefined) => (value === undefined ? undefined : Number(value));
const runs = whole(values.runs);
const workers = whole(values.workers);
const concurrency = whole(values.concurrency);
const steps = whole(values.steps);
const minThroughput = Number(values["min-throughput"] ?? 0);

const report = await runBench({
  ...(runs === undefined ? {} : { runs }),
  ...(workers === undefined ? {} : { workers }),
  ...(concurrency === undefined ? {} : { concurrency }),
  ...(steps === undefined ? {} : { steps }),
  ...(values["database-url"] ? { adminUrl: values["database-url"] } : {}),
});

const dir = resolve(values["report-dir"] ?? join("bench", "reports"));
await mkdir(dir, { recursive: true });
const file = join(dir, `bench-${report.startedAt.replace(/[:.]/g, "-")}.json`);
await writeFile(file, `${JSON.stringify(report, null, 2)}\n`);

const s = report.settings;
console.log(`${report.completed} runs (${s.steps} steps and one transaction each), ${s.workers} workers x ${s.concurrency}`);
console.log(`throughput ${report.runsPerSecond.toFixed(1)} runs/s, ${report.stepsPerSecond.toFixed(1)} steps/s; enqueue ${report.enqueuePerSecond.toFixed(0)} runs/s`);
console.log(`latency p50 ${report.latencyMs.p50} ms, p95 ${report.latencyMs.p95} ms, p99 ${report.latencyMs.p99} ms; claim ${report.claimLatencyMs.mean} ms on average`);
console.log(`report: ${file}`);

const passed = report.failed === 0 && report.runsPerSecond >= minThroughput;
if (!passed) console.error(`FAILED: ${report.failed} failed runs; ${report.runsPerSecond.toFixed(1)} runs/s against a minimum of ${minThroughput}`);
process.exitCode = passed ? 0 : 1;
