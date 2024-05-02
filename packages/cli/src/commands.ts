import {
  decode,
  findTenant,
  FINAL_STATUSES,
  getHistory,
  getRun,
  listRuns,
  listSchedules,
  loadAttempts,
  loadSteps,
  requestCancel,
  retryRun,
  sendSignal,
  setSchedulePaused,
  type Connectable,
  type Queryable,
  type RunStatus,
} from "@tenaz/core";
import { parseArgs } from "node:util";
import { formatTable, isoOrDash, preview, toJson } from "./format.ts";

export interface CommandContext {
  /** A pg pool: some commands need a transaction. */
  readonly db: Queryable & Connectable;
}

export interface CommandResult {
  /** 0 done, 1 failed (e.g. not found), 2 wrong usage. */
  readonly code: number;
  readonly lines: string[];
}

export const USAGE = [
  "Usage: tenaz <command> [options]",
  "",
  "  list [--status s] [--workflow w] [--queue q] [--tenant t] [--limit n]   runs, newest first",
  "  inspect <run>                                                         a run and its steps",
  "  history <run>                                                         a run's history, in order",
  "  retry <run>                                                           retry a failed run from its last checkpoint",
  "  cancel <run> [--reason r]                                             cancel a run and its children",
  "  signal <run> <name> [--payload json] [--dedup-key k]                  send a signal",
  "  schedules [pause|resume <name>] [--tenant t] [--namespace n]          list, pause or resume schedules",
  "",
  "  --json for machine-readable output; --database-url or DATABASE_URL to pick the database.",
];

const STATUSES = new Set<RunStatus>(["pending", "running", "sleeping", "waiting", "succeeded", "failed", "cancelled"]);

class UsageError extends Error {}

/** Runs one CLI command and returns what to print. Never exits the process. */
export async function runCommand(argv: readonly string[], context: CommandContext): Promise<CommandResult> {
  let parsed;
  try {
    parsed = parseArgs({
      args: [...argv],
      allowPositionals: true,
      options: {
        json: { type: "boolean" },
        status: { type: "string" },
        workflow: { type: "string" },
        queue: { type: "string" },
        tenant: { type: "string" },
        namespace: { type: "string" },
        limit: { type: "string" },
        reason: { type: "string" },
        payload: { type: "string" },
        "dedup-key": { type: "string" },
        "database-url": { type: "string" },
      },
    });
  } catch (error) {
    return usage((error as Error).message);
  }
  const { values, positionals } = parsed;
  const [command, ...args] = positionals;
  const db = context.db;

  try {
    switch (command) {
      case "list":
        return await list(db, values);
      case "inspect":
        return await inspect(db, need(args[0], "a run id"), values.json === true);
      case "history":
        return await history(db, need(args[0], "a run id"), values.json === true);
      case "retry":
        return await retry(db, need(args[0], "a run id"));
      case "cancel":
        return await cancel(db, need(args[0], "a run id"), values.reason);
      case "signal":
        return await signal(db, need(args[0], "a run id"), need(args[1], "a signal name"), values.payload, values["dedup-key"]);
      case "schedules":
        return await schedules(db, args, values);
      case undefined:
      case "help":
        return { code: command === "help" ? 0 : 2, lines: USAGE };
      default:
        return usage(`Unknown command "${command}"`);
    }
  } catch (error) {
    if (error instanceof UsageError) return usage(error.message);
    return { code: 1, lines: [`error: ${(error as Error).message}`] };
  }
}

function usage(message: string): CommandResult {
  return { code: 2, lines: [message, "", ...USAGE] };
}

function need(value: string | undefined, what: string): string {
  if (!value) throw new UsageError(`Missing ${what}`);
  return value;
}

function notFound(what: string): CommandResult {
  return { code: 1, lines: [`${what} not found`] };
}

async function list(
  db: Queryable,
  values: { status?: string; workflow?: string; queue?: string; tenant?: string; limit?: string; json?: boolean },
): Promise<CommandResult> {
  if (values.status !== undefined && !STATUSES.has(values.status as RunStatus)) throw new UsageError(`Unknown status "${values.status}"`);
  const limit = values.limit === undefined ? 50 : Number(values.limit);
  if (!Number.isInteger(limit) || limit < 1) throw new UsageError("--limit must be a positive whole number");
  let tenantId: string | null = null;
  if (values.tenant !== undefined) {
    tenantId = await findTenant(db, values.tenant);
    if (!tenantId) return notFound(`tenant ${values.tenant}`);
  }
  const runs = await listRuns(db, {
    tenantId,
    status: (values.status as RunStatus | undefined) ?? null,
    workflowName: values.workflow ?? null,
    queue: values.queue ?? null,
    limit,
  });
  if (values.json) {
    return {
      code: 0,
      lines: [
        toJson(
          runs.map((r) => ({
            id: r.id,
            workflow: r.workflowName,
            version: r.workflowVersion,
            status: r.status,
            queue: r.queue,
            tenantId: r.tenantId,
            createdAt: r.createdAt,
            finishedAt: r.finishedAt,
          })),
        ),
      ],
    };
  }
  return {
    code: 0,
    lines: formatTable(
      ["ID", "WORKFLOW", "STATUS", "QUEUE", "CREATED", "FINISHED"],
      runs.map((r) => [r.id, `${r.workflowName}@${r.workflowVersion}`, r.status, r.queue, isoOrDash(r.createdAt), isoOrDash(r.finishedAt)]),
    ),
  };
}

async function inspect(db: Queryable, runId: string, json: boolean): Promise<CommandResult> {
  const run = await getRun(db, runId);
  if (!run) return notFound(`run ${runId}`);
  const [steps, attempts] = await Promise.all([loadSteps(db, runId), loadAttempts(db, runId)]);
  const attemptCount = [...attempts.values()].reduce((sum, a) => sum + a.attempts, 0);
  const stepRows = steps.map((s) => ({
    seq: s.seq,
    kind: s.kind,
    name: s.name,
    status: s.status,
    output: s.status === "completed" ? decode(s.encodedOutput) : undefined,
    error: s.error,
    wakeAt: s.wakeAt,
  }));
  if (json) return { code: 0, lines: [toJson({ run, steps: stepRows, attempts: attemptCount })] };

  const lines = [
    `run       ${run.id}`,
    `workflow  ${run.workflowName}@${run.workflowVersion}`,
    `status    ${run.status}${run.cancelRequested && !FINAL_STATUSES.has(run.status) ? " (cancel requested)" : ""}`,
    `queue     ${run.queue}   namespace ${run.namespace}   priority ${run.priority}`,
    `created   ${isoOrDash(run.createdAt)}   started ${isoOrDash(run.startedAt)}   finished ${isoOrDash(run.finishedAt)}`,
    `claims    ${run.claims}   recoveries ${run.recoveries}   failed attempts ${attemptCount}`,
    `input     ${preview(run.input)}`,
    `output    ${run.status === "succeeded" ? preview(run.output) : "-"}`,
    `error     ${run.error ? `${run.error.name}: ${run.error.message}` : "-"}`,
    "",
    "steps:",
    ...formatTable(
      ["SEQ", "KIND", "NAME", "STATUS", "RESULT"],
      stepRows.map((s) => [
        String(s.seq),
        s.kind,
        s.name,
        s.status,
        s.status === "completed" ? preview(s.output) : s.status === "failed" ? (s.error?.message ?? "-") : `waiting until ${isoOrDash(s.wakeAt)}`,
      ]),
    ),
  ];
  return { code: 0, lines };
}

async function history(db: Queryable, runId: string, json: boolean): Promise<CommandResult> {
  if (!(await getRun(db, runId))) return notFound(`run ${runId}`);
  const events = await getHistory(db, runId);
  if (json) return { code: 0, lines: [toJson(events)] };
  return {
    code: 0,
    lines: formatTable(
      ["ID", "TYPE", "SEQ", "TOKEN", "AT", "DATA"],
      events.map((e) => [e.id, e.type, e.seq === null ? "-" : String(e.seq), e.fencingToken === null ? "-" : String(e.fencingToken), e.at.toISOString(), e.data ? preview(e.data, 80) : "-"]),
    ),
  };
}

async function retry(db: Queryable & Connectable, runId: string): Promise<CommandResult> {
  const result = await retryRun(db, { runId });
  if (!result) return notFound(`run ${runId}`);
  if (!result.retried) return { code: 0, lines: [`run ${runId} was not retried: it has not failed (status ${result.status})`] };
  const from = result.fromSeq === null ? "the start of its replay" : `step ${result.fromSeq}`;
  return { code: 0, lines: [`run ${runId} retried from ${from}`] };
}

async function cancel(db: Queryable, runId: string, reason: string | undefined): Promise<CommandResult> {
  const result = await requestCancel(db, { runId, reason: reason ?? null });
  if (!result) return notFound(`run ${runId}`);
  if (!result.requested) return { code: 0, lines: [`run ${runId} has already finished (${result.status})`] };
  return { code: 0, lines: [`cancellation requested for run ${runId} (status now ${result.status})`] };
}

async function signal(
  db: Queryable & Connectable,
  runId: string,
  name: string,
  payloadText: string | undefined,
  dedupKey: string | undefined,
): Promise<CommandResult> {
  let payload: unknown = null;
  if (payloadText !== undefined) {
    try {
      payload = JSON.parse(payloadText);
    } catch {
      throw new UsageError("--payload must be JSON, e.g. '{\"approved\": true}' or '\"text\"'");
    }
  }
  const sent = await sendSignal(db, { runId, name, payload, dedupKey: dedupKey ?? null });
  if (!sent) return notFound(`run ${runId}`);
  return { code: 0, lines: [`signal ${name} sent to run ${runId}${sent.duplicate ? " (duplicate dedup key, ignored)" : ""}`] };
}

async function schedules(
  db: Queryable,
  args: readonly string[],
  values: { tenant?: string; namespace?: string; json?: boolean },
): Promise<CommandResult> {
  const tenantName = values.tenant ?? "default";
  const tenantId = await findTenant(db, tenantName);
  if (!tenantId) return notFound(`tenant ${tenantName}`);
  const namespace = values.namespace ?? "default";
  const [action, name] = args;

  if (action === "pause" || action === "resume") {
    const schedule = await setSchedulePaused(db, { tenantId, namespace, name: need(name, "a schedule name"), paused: action === "pause" });
    if (!schedule) return notFound(`schedule ${name ?? ""}`);
    return {
      code: 0,
      lines: [action === "pause" ? `schedule ${schedule.name} paused` : `schedule ${schedule.name} resumed, next at ${schedule.nextFireAt.toISOString()}`],
    };
  }
  if (action !== undefined) throw new UsageError(`Unknown schedules action "${action}"`);

  const all = await listSchedules(db, { tenantId, namespace });
  if (values.json) return { code: 0, lines: [toJson(all)] };
  return {
    code: 0,
    lines: formatTable(
      ["NAME", "CRON", "TIMEZONE", "WORKFLOW", "QUEUE", "NEXT", "PAUSED"],
      all.map((s) => [s.name, s.cron, s.timezone, `${s.workflowName}@${s.workflowVersion}`, s.queue, s.nextFireAt.toISOString(), s.paused ? "yes" : "no"]),
    ),
  };
}
