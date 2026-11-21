import { decode, encodeText } from "./codec.ts";
import { isUuid, requireName, toBigInt, type Queryable } from "./db.ts";
import type { SerializedError } from "./errors.ts";
import { sql } from "./sql.ts";

export type RunStatus = "pending" | "running" | "sleeping" | "waiting" | "succeeded" | "failed" | "cancelled";

export const FINAL_STATUSES: ReadonlySet<RunStatus> = new Set(["succeeded", "failed", "cancelled"]);

export interface RunRecord {
  readonly id: string;
  readonly tenantId: string;
  readonly namespace: string;
  readonly queue: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  readonly status: RunStatus;
  readonly input: unknown;
  readonly output: unknown;
  readonly error: SerializedError | null;
  readonly idempotencyKey: string | null;
  readonly parentRunId: string | null;
  readonly priority: number;
  readonly availableAt: Date | null;
  readonly leaseOwner: string | null;
  readonly leaseExpiresAt: Date | null;
  readonly fencingToken: bigint;
  readonly claims: number;
  readonly recoveries: number;
  readonly maxRecoveries: number;
  readonly cancelRequested: boolean;
  readonly createdAt: Date;
  readonly startedAt: Date | null;
  readonly finishedAt: Date | null;
  /** What the run was started with for tracing, e.g. { traceparent }. */
  readonly traceContext: Readonly<Record<string, string>> | null;
}

export interface StartRunParams {
  readonly tenantId: string;
  readonly namespace: string;
  readonly queue: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  readonly input: unknown;
  /** Starting twice with the same key in the same tenant and namespace returns the first run. */
  readonly idempotencyKey?: string | null;
  /** Higher runs are claimed first. Defaults to 0. */
  readonly priority?: number;
  /** Saved with the run for tracing (design 6.4), e.g. { traceparent }. */
  readonly traceContext?: Readonly<Record<string, string>> | null;
}

export interface StartRunResult {
  readonly id: string;
  /** False when the idempotency key already belonged to a run. */
  readonly created: boolean;
}

export async function ensureTenant(db: Queryable, name: string): Promise<string> {
  requireName(name, "Tenant name");
  const { rows } = await db.query<{ id: string }>(sql("ensure_tenant"), [name]);
  return rows[0]!.id;
}

export async function startRun(db: Queryable, params: StartRunParams): Promise<StartRunResult> {
  requireName(params.namespace, "Namespace");
  requireName(params.queue, "Queue");
  requireName(params.workflowName, "Workflow name");
  requireName(params.workflowVersion, "Workflow version");
  const priority = params.priority ?? 0;
  if (!Number.isInteger(priority)) throw new TypeError("Priority must be an integer");
  const key = params.idempotencyKey ?? null;
  const input = encodeText(params.input);

  const created = await db.query<{ id: string }>(sql("start_run"), [
    params.tenantId,
    params.namespace,
    params.queue,
    params.workflowName,
    params.workflowVersion,
    input,
    key,
    priority,
    params.traceContext ? JSON.stringify(params.traceContext) : null,
  ]);
  if (created.rows[0]) return { id: created.rows[0].id, created: true };

  // Only a conflicting idempotency key returns nothing. The insert waited for that run to commit.
  const existing = await db.query<{ id: string }>(sql("find_run_by_key"), [params.tenantId, params.namespace, key]);
  if (!existing.rows[0]) throw new Error(`The run with idempotency key ${String(key)} disappeared; try again`);
  return { id: existing.rows[0].id, created: false };
}

export async function getRun(db: Queryable, runId: string): Promise<RunRecord | null> {
  if (!isUuid(runId)) return null;
  const { rows } = await db.query<RunRow>(sql("get_run"), [runId]);
  return rows[0] ? toRunRecord(rows[0]) : null;
}

export interface ListRunsFilter {
  readonly tenantId?: string | null;
  readonly status?: RunStatus | null;
  readonly workflowName?: string | null;
  readonly queue?: string | null;
  /** Defaults to 50. */
  readonly limit?: number;
}

/** Runs matching the filter, newest first. */
export async function listRuns(db: Queryable, filter: ListRunsFilter = {}): Promise<RunRecord[]> {
  const limit = filter.limit ?? 50;
  if (!Number.isInteger(limit) || limit < 1) throw new TypeError("limit must be a positive integer");
  const { rows } = await db.query<RunRow>(sql("list_runs"), [
    filter.tenantId ?? null,
    filter.status ?? null,
    filter.workflowName ?? null,
    filter.queue ?? null,
    limit,
  ]);
  return rows.map(toRunRecord);
}

interface RunRow {
  id: string;
  tenant_id: string;
  namespace: string;
  queue: string;
  workflow_name: string;
  workflow_version: string;
  status: RunStatus;
  input: unknown;
  output: unknown;
  error: unknown;
  idempotency_key: string | null;
  parent_run_id: string | null;
  priority: number;
  available_at: Date | null;
  lease_owner: string | null;
  lease_expires_at: Date | null;
  fencing_token: string;
  claims: number;
  recoveries: number;
  max_recoveries: number;
  cancel_requested: boolean;
  created_at: Date;
  started_at: Date | null;
  finished_at: Date | null;
  trace_context: Record<string, string> | null;
}

function toRunRecord(row: RunRow): RunRecord {
  return {
    id: row.id,
    tenantId: row.tenant_id,
    namespace: row.namespace,
    queue: row.queue,
    workflowName: row.workflow_name,
    workflowVersion: row.workflow_version,
    status: row.status,
    input: decode(row.input),
    output: decode(row.output),
    error: row.error === null ? null : (decode(row.error) as SerializedError),
    idempotencyKey: row.idempotency_key,
    parentRunId: row.parent_run_id,
    priority: row.priority,
    availableAt: row.available_at,
    leaseOwner: row.lease_owner,
    leaseExpiresAt: row.lease_expires_at,
    fencingToken: toBigInt(row.fencing_token),
    claims: row.claims,
    recoveries: row.recoveries,
    maxRecoveries: row.max_recoveries,
    cancelRequested: row.cancel_requested,
    createdAt: row.created_at,
    startedAt: row.started_at,
    finishedAt: row.finished_at,
    traceContext: row.trace_context,
  };
}
