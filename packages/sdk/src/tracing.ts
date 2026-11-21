import type { SerializedError } from "@tenaz/core";
import type { RunOutcome } from "./executor.ts";
import type { Logger } from "./logger.ts";

/**
 * Hooks for tracing (design 6.4): one span per execution of a run and one per step attempt. Tenaz has no tracing
 * dependency; wrap your tracer (OpenTelemetry or another) in this interface. A tracer that throws is ignored.
 */
export interface Tracer {
  startRun(run: TracedRun): RunSpan;
}

export interface TracedRun {
  readonly runId: string;
  readonly workflowName: string;
  readonly workflowVersion: string;
  /** 1 for the first execution; more after recoveries, sleeps and waits. */
  readonly claims: number;
  /** What tenaz.start saved with the run, e.g. { traceparent }. The same on every execution; children inherit it. */
  readonly traceContext: Readonly<Record<string, string>> | null;
}

export interface RunSpan {
  startStep(step: TracedStep): StepSpan;
  end(outcome: RunOutcome, error?: SerializedError | null): void;
}

export interface TracedStep {
  readonly name: string;
  readonly seq: number;
  readonly kind: "step" | "tx";
  readonly attempt: number;
}

export interface StepSpan {
  end(error?: SerializedError | null): void;
}

const NO_STEP: StepSpan = { end() {} };
const NO_RUN: RunSpan = { startStep: () => NO_STEP, end() {} };

/** Starts a run span through `tracer`, so that nothing the tracer throws can reach the run. */
export function startRunSpan(tracer: Tracer | undefined, run: TracedRun, logger: Logger): RunSpan {
  if (!tracer) return NO_RUN;
  const guard = <T>(what: string, fn: () => T, fallback: T): T => {
    try {
      return fn();
    } catch (error) {
      logger.warn(`tracer failed in ${what}`, { runId: run.runId, error });
      return fallback;
    }
  };
  const span = guard("startRun", () => tracer.startRun(run), NO_RUN);
  return {
    startStep: (step) => {
      const stepSpan = guard("startStep", () => span.startStep(step), NO_STEP);
      return { end: (error) => guard("step end", () => stepSpan.end(error ?? null), undefined) };
    },
    end: (outcome, error) => guard("run end", () => span.end(outcome, error ?? null), undefined),
  };
}
