// pnpm chaos --seed 123 [--workers 3] [--runs 60] [--duration 15000] [--faults kill,pause,restart-postgres | none]
//            [--database-url postgres://...] [--report-dir chaos/reports] [--keep-database]
import { mkdir, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { FAULT_KINDS, type FaultKind } from "./faults.ts";
import { runChaos } from "./harness.ts";

const { values } = parseArgs({
  options: {
    seed: { type: "string" },
    workers: { type: "string" },
    runs: { type: "string" },
    duration: { type: "string" },
    faults: { type: "string" },
    "database-url": { type: "string" },
    "report-dir": { type: "string" },
    "keep-database": { type: "boolean" },
  },
});

const number = (value: string | undefined, name: string): number | undefined => {
  if (value === undefined) return undefined;
  const parsed = Number(value);
  if (!Number.isInteger(parsed) || parsed < 0) throw new Error(`--${name} must be a whole number`);
  return parsed;
};

const faults = values.faults === "none" ? [] : (values.faults?.split(",").map((f) => f.trim()) as FaultKind[] | undefined);
for (const fault of faults ?? []) {
  if (!FAULT_KINDS.includes(fault)) throw new Error(`Unknown fault "${fault}". Use ${FAULT_KINDS.join(", ")}`);
}

const seed = number(values.seed, "seed") ?? Math.floor(Math.random() * 1_000_000_000);
console.error(`chaos seed ${seed}`);

const workers = number(values.workers, "workers");
const runs = number(values.runs, "runs");
const durationMs = number(values.duration, "duration");
const report = await runChaos({
  seed,
  ...(workers === undefined ? {} : { workers }),
  ...(runs === undefined ? {} : { runs }),
  ...(durationMs === undefined ? {} : { durationMs }),
  ...(faults ? { faults } : {}),
  ...(values["database-url"] ? { adminUrl: values["database-url"] } : {}),
  keepDatabase: values["keep-database"] ?? false,
  log: (message) => console.error(message),
});

const dir = resolve(values["report-dir"] ?? join("chaos", "reports"));
await mkdir(dir, { recursive: true });
const file = join(dir, `chaos-${seed}-${report.startedAt.replace(/[:.]/g, "-")}.json`);
await writeFile(file, `${JSON.stringify(report, null, 2)}\n`);

const passed = report.check.ok && report.settled;
console.error(`${passed ? "PASSED" : "FAILED"} seed ${seed}; report: ${file}`);
const dead = report.health.tables.reduce((sum, t) => sum + t.dead, 0);
console.error(`  queues left: ${report.health.depth.length}; dead rows: ${dead}; oldest transaction: ${report.health.oldestTransactionSeconds.toFixed(1)} s`);
for (const violation of report.check.violations.slice(0, 20)) {
  console.error(`  ${violation.invariant} ${violation.runId ?? ""} ${violation.detail}`);
}
if (!report.settled) console.error("  runs were still open when the settle timeout ran out");
process.exitCode = passed ? 0 : 1;
