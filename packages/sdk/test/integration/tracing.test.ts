import { getRun } from "@tenaz/core";
import { useTestDatabase, waitFor } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { defineWorkflow, silentLogger, Tenaz, type RunSpan, type Tracer, type Workflow } from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 12 });

let tenaz: Tenaz;
beforeAll(() => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "tracing-tests", logger: silentLogger });
});
afterAll(async () => {
  await tenaz.close();
});

interface Recorded {
  runs: { runId: string; workflow: string; claims: number; context: Record<string, string> | null; outcome?: string; error?: string }[];
  steps: { runId: string; name: string; seq: number; kind: string; attempt: number; error?: string }[];
}

function recordingTracer(): { tracer: Tracer; recorded: Recorded } {
  const recorded: Recorded = { runs: [], steps: [] };
  const tracer: Tracer = {
    startRun(run): RunSpan {
      const entry: Recorded["runs"][number] = { runId: run.runId, workflow: run.workflowName, claims: run.claims, context: run.traceContext };
      recorded.runs.push(entry);
      return {
        startStep(step) {
          const stepEntry: Recorded["steps"][number] = { runId: run.runId, name: step.name, seq: step.seq, kind: step.kind, attempt: step.attempt };
          recorded.steps.push(stepEntry);
          return {
            end(error) {
              if (error) stepEntry.error = error.message;
            },
          };
        },
        end(outcome, error) {
          entry.outcome = outcome;
          if (error) entry.error = error.message;
        },
      };
    },
  };
  return { tracer, recorded };
}

function work(workflows: Workflow<never, unknown>[], tracer: Tracer, queue = `q-${randomUUID()}`): string {
  void tenaz.worker({ queue, workflows, pollMs: 50, tracer }).run();
  return queue;
}

describe("tracing", () => {
  it("gives the tracer a span per run execution and per step attempt, with the saved trace context", async () => {
    const { tracer, recorded } = recordingTracer();
    const wf = defineWorkflow({ name: "traced", version: "1" }, async (ctx) => {
      await ctx.step("call", ({ attempt }) => {
        if (attempt === 1) throw new Error("first try fails");
        return "ok";
      }, { retries: 1, backoff: { initial: 10 } });
      await ctx.tx("write", async (sql) => {
        await sql.query("select 1");
        return "written";
      });
      return "done";
    });
    const context = { traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" };
    const run = await tenaz.start(wf, null, { queue: work([wf], tracer), traceContext: context });
    await run.result({ timeoutMs: 10_000 });
    await waitFor(() => (recorded.runs[0]?.outcome ? true : undefined));

    expect((await getRun(db.pool, run.id))?.traceContext).toEqual(context);
    expect(recorded.runs).toEqual([{ runId: run.id, workflow: "traced", claims: 1, context, outcome: "succeeded" }]);
    expect(recorded.steps).toEqual([
      { runId: run.id, name: "call", seq: 1, kind: "step", attempt: 1, error: "first try fails" },
      { runId: run.id, name: "call", seq: 1, kind: "step", attempt: 2 },
      { runId: run.id, name: "write", seq: 2, kind: "tx", attempt: 1 },
    ]);
  });

  it("passes the context to every execution, and to child runs", async () => {
    const { tracer, recorded } = recordingTracer();
    const child = defineWorkflow({ name: "traced-child", version: "1" }, async (ctx) => ctx.step("work", () => 1));
    const parent = defineWorkflow({ name: "traced-parent", version: "1" }, async (ctx) => ctx.child("kid", child, null));
    const context = { traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01" };
    const run = await tenaz.start(parent, null, { queue: work([parent, child], tracer), traceContext: context });
    await run.result({ timeoutMs: 10_000 });
    await waitFor(() => (recorded.runs.filter((r) => r.outcome).length >= 3 ? true : undefined));

    const parentRuns = recorded.runs.filter((r) => r.workflow === "traced-parent");
    expect(parentRuns.map((r) => [r.claims, r.outcome])).toEqual([
      [1, "suspended"],
      [2, "succeeded"],
    ]);
    expect(recorded.runs.every((r) => r.context?.["traceparent"] === context.traceparent)).toBe(true);
  });

  it("never lets a broken tracer fail a run", async () => {
    const broken: Tracer = {
      startRun() {
        throw new Error("tracing backend down");
      },
    };
    const wf = defineWorkflow({ name: "untraced", version: "1" }, async (ctx) => ctx.step("s", () => "fine"));
    const run = await tenaz.start(wf, null, { queue: work([wf], broken) });
    expect(await run.result({ timeoutMs: 10_000 })).toBe("fine");
    expect((await getRun(db.pool, run.id))?.traceContext).toBeNull();
  });
});
