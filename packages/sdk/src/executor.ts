import {
  decode,
  finishRun,
  loadAttempts,
  loadSteps,
  recordHistory,
  releaseRun,
  SerializationError,
  serializeError,
  type AttemptRecord,
  type ClaimedRun,
  type Queryable,
  type SerializedError,
  type StepRecord,
} from "@tenaz/core";
import { RunContext } from "./context.ts";
import { CancelledError, WorkerStoppingError } from "./errors.ts";
import type { Logger } from "./logger.ts";
import { startRunSpan, type Tracer } from "./tracing.ts";
import type { Workflow, WorkflowRegistry } from "./workflow.ts";

/**
 * - succeeded / failed: the run reached a final state.
 * - lease_lost: another worker owns the run now; this one wrote nothing after losing it.
 * - stopped: the worker is shutting down; it gives the run back.
 * - cancelled: the run was asked to cancel, and has ended as cancelled.
 * - suspended: the run gave up its lease to wait (a long retry delay, a sleep, a signal or a child).
 * - abandoned: Tenaz's database failed mid-way; the lease will expire and the reaper recovers the run.
 */
export type RunOutcome = "succeeded" | "failed" | "cancelled" | "suspended" | "lease_lost" | "stopped" | "abandoned";

export interface ExecutorDeps {
  readonly db: Queryable;
  readonly workerId: string;
  readonly registry: WorkflowRegistry;
  readonly logger: Logger;
  /** Retry delays longer than this sleep in the database instead of in memory. Defaults to 5 s. */
  readonly longRetryDelayMs?: number;
  /** Gets a span per execution and per step attempt (design 6.4). */
  readonly tracer?: Tracer | undefined;
}

type Settled = { readonly ok: true; readonly value: unknown } | { readonly ok: false; readonly error: unknown };

/** Executes one claimed run from the top, replaying its saved steps, and moves it to its next state. */
export async function executeRun(
  claimed: ClaimedRun,
  deps: ExecutorDeps,
  signal?: AbortSignal,
  cancelSignal?: AbortSignal,
): Promise<RunOutcome> {
  const { db, workerId, registry, logger } = deps;
  const lease = { runId: claimed.id, fencingToken: claimed.fencingToken, workerId };
  const fields = { runId: claimed.id, workflow: claimed.workflowName, version: claimed.workflowVersion, token: claimed.fencingToken };

  const workflow = registry.get(claimed.workflowName, claimed.workflowVersion);
  if (!workflow) {
    logger.error("claimed a workflow that is not registered", fields);
    await releaseRun(db, lease).catch(() => false);
    return "abandoned";
  }

  let steps: StepRecord[];
  let attempts: Map<number, AttemptRecord>;
  try {
    [steps, attempts] = await Promise.all([loadSteps(db, claimed.id), loadAttempts(db, claimed.id)]);
  } catch (error) {
    logger.warn("could not load the run's steps; the reaper will recover it", { ...fields, error });
    return "abandoned";
  }

  const span = startRunSpan(
    deps.tracer,
    { runId: claimed.id, workflowName: claimed.workflowName, workflowVersion: claimed.workflowVersion, claims: claimed.claims, traceContext: claimed.traceContext },
    logger,
  );
  const outcome = await execute(workflow);
  span.end(outcome.outcome, outcome.error);
  return outcome.outcome;

  async function execute(workflow: Workflow<never, unknown>): Promise<{ outcome: RunOutcome; error?: SerializedError }> {
    const ctx = new RunContext({
      db,
      runId: claimed.id,
      fencingToken: claimed.fencingToken,
      workerId,
      workflowName: claimed.workflowName,
      workflowVersion: claimed.workflowVersion,
      steps,
      attempts,
      signal,
      cancelRequested: claimed.cancelRequested,
      cancelSignal,
      span,
      ...(deps.longRetryDelayMs === undefined ? {} : { longRetryDelayMs: deps.longRetryDelayMs }),
    });

    let result: Settled;
    try {
      const input = decode(claimed.encodedInput);
      const value = await workflow.run(ctx, input as never);
      ctx.assertFullyReplayed();
      result = { ok: true, value };
    } catch (error) {
      result = { ok: false, error };
    } finally {
      ctx.close();
    }

    const problem = ctx.problem;
    if (problem?.kind === "engine") {
      logger.warn("lost the database mid-run; the reaper will recover it", { ...fields, error: problem.error });
      return { outcome: "abandoned" };
    }
    if (problem?.kind === "lease_lost") return { outcome: await noteLeaseLost(problem.error.message) };
    if (problem?.kind === "suspended") return { outcome: "suspended" };
    if (signal?.aborted) {
      if (signal.reason instanceof WorkerStoppingError) return { outcome: "stopped" };
      return { outcome: await noteLeaseLost("aborted by the worker") };
    }
    if (problem?.kind === "non_determinism") result = { ok: false, error: problem.error };

    if (ctx.cancelDelivered && problem?.kind !== "non_determinism") {
      try {
        const finished = await finishRun(db, { ...lease, status: "cancelled", error: serializeError(new CancelledError()) });
        if (!finished) return { outcome: await noteLeaseLost("finish rejected") };
      } catch (error) {
        logger.warn("could not finish the run; the reaper will recover it", { ...fields, error });
        return { outcome: "abandoned" };
      }
      logger.debug("run cancelled", fields);
      return { outcome: "cancelled", error: serializeError(new CancelledError()) };
    }

    try {
      let finished: boolean;
      if (result.ok) {
        try {
          finished = await finishRun(db, { ...lease, status: "succeeded", output: result.value });
        } catch (error) {
          if (!(error instanceof SerializationError)) throw error;
          result = { ok: false, error };
          finished = await finishRun(db, { ...lease, status: "failed", error: serializeError(error) });
        }
      } else {
        finished = await finishRun(db, { ...lease, status: "failed", error: serializeError(result.error) });
      }
      if (!finished) return { outcome: await noteLeaseLost("finish rejected") };
    } catch (error) {
      logger.warn("could not finish the run; the reaper will recover it", { ...fields, error });
      return { outcome: "abandoned" };
    }

    logger.debug(result.ok ? "run succeeded" : "run failed", fields);
    return result.ok ? { outcome: "succeeded" } : { outcome: "failed", error: serializeError(result.error) };
  }

  async function noteLeaseLost(reason: string): Promise<RunOutcome> {
    logger.info("lost the lease; another worker owns the run", { ...fields, reason });
    await recordHistory(db, { ...lease, type: "lease_lost", data: { reason } }).catch(() => {});
    return "lease_lost";
  }
}
