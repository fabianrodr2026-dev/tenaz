import type { WorkflowRef } from "@tenaz/core";
import type { WorkflowContext } from "./context.ts";

export interface WorkflowDefinition {
  /** Stable name, e.g. "cobro.issueDocument". */
  readonly name: string;
  /** Runs keep the version they started with; a worker only claims versions it has registered. */
  readonly version: string;
}

export interface Workflow<I = unknown, O = unknown> extends WorkflowDefinition {
  run(ctx: WorkflowContext, input: I): Promise<O>;
}

/**
 * Defines a workflow. The function may run many times for one run (replay), so it must be deterministic:
 * time, randomness and I/O belong inside steps.
 */
export function defineWorkflow<I, O>(
  definition: WorkflowDefinition,
  fn: (ctx: WorkflowContext, input: I) => O | Promise<O>,
): Workflow<I, Awaited<O>> {
  requireText(definition.name, "Workflow name");
  requireText(definition.version, "Workflow version");
  return Object.freeze({
    name: definition.name,
    version: definition.version,
    run: async (ctx: WorkflowContext, input: I): Promise<Awaited<O>> => await fn(ctx, input),
  });
}

/** The workflows a worker can execute, by exact name and version. */
export class WorkflowRegistry {
  readonly #byKey = new Map<string, Workflow<never, unknown>>();

  constructor(workflows: readonly Workflow<never, unknown>[]) {
    for (const workflow of workflows) {
      const key = keyOf(workflow.name, workflow.version);
      if (this.#byKey.has(key)) throw new Error(`Workflow ${key} is registered twice`);
      this.#byKey.set(key, workflow);
    }
  }

  get(name: string, version: string): Workflow<never, unknown> | undefined {
    return this.#byKey.get(keyOf(name, version));
  }

  refs(): WorkflowRef[] {
    return [...this.#byKey.values()].map((w) => ({ name: w.name, version: w.version }));
  }

  get size(): number {
    return this.#byKey.size;
  }
}

function keyOf(name: string, version: string): string {
  return `${name}@${version}`;
}

function requireText(value: string, what: string): void {
  if (typeof value !== "string" || value.trim() === "") throw new TypeError(`${what} must be a non-empty string`);
}
