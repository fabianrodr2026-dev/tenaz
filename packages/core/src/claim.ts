import { toBigInt, requireName, type Queryable } from "./db.ts";
import { sql } from "./sql.ts";

export interface WorkflowRef {
  readonly name: string;
  readonly version: string;
}

export interface ClaimParams {
  readonly queue: string;
  /** How many runs to take at most. */
  readonly limit: number;
  /** Stored as the lease owner. A new id per worker process. */
  readonly workerId: string;
  /** Lease length, measured with the database clock. */
  readonly leaseMs: number;
  /** Only runs of these exact names and versions are claimed (design 3.10, pinned versions). */
  readonly workflows: readonly WorkflowRef[];
}

export interface ClaimedRun {
  readonly id: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  /** The run's input as stored. Decode it with the codec; a bad input should fail only this run. */
  readonly encodedInput: unknown;
  /** Every later write for this run must present this token. */
  readonly fencingToken: bigint;
  readonly cancelRequested: boolean;
  /** How many times the run has been claimed, this claim included. */
  readonly claims: number;
  readonly traceContext: Readonly<Record<string, string>> | null;
}

export async function claimRuns(db: Queryable, params: ClaimParams): Promise<ClaimedRun[]> {
  requireName(params.queue, "Queue");
  if (!Number.isInteger(params.limit) || params.limit < 1) throw new TypeError("Claim limit must be a positive integer");
  if (!Number.isFinite(params.leaseMs) || params.leaseMs <= 0) throw new TypeError("Lease must be a positive number of ms");
  if (params.workflows.length === 0) return [];

  const { rows } = await db.query<{
    id: string;
    workflow_name: string;
    workflow_version: string;
    input: unknown;
    fencing_token: string;
    cancel_requested: boolean;
    claims: number;
    trace_context: Record<string, string> | null;
  }>(sql("claim"), [
    params.queue,
    params.limit,
    params.workerId,
    params.leaseMs,
    params.workflows.map((w) => w.name),
    params.workflows.map((w) => w.version),
  ]);

  return rows.map((row) => ({
    id: row.id,
    workflowName: row.workflow_name,
    workflowVersion: row.workflow_version,
    encodedInput: row.input,
    fencingToken: toBigInt(row.fencing_token),
    cancelRequested: row.cancel_requested,
    claims: row.claims,
    traceContext: row.trace_context,
  }));
}
