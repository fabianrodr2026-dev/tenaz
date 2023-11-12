import { defineWorkflow } from "@tenaz/sdk";
import { mockClient } from "./mock.ts";
import { valueFor } from "./random.ts";

export interface LinearInput {
  /** How many calls to the recording mock. */
  readonly steps: number;
  readonly seed: number;
}

export interface LinearOutput {
  readonly total: number;
}

/** Calls the recording mock once per step (ctx.step, at-least-once) and adds up what it applied. */
export function createLinearWorkflow(mockUrl: string) {
  const mock = mockClient(mockUrl);
  return defineWorkflow({ name: "chaos.linear", version: "1" }, async (ctx, input: LinearInput): Promise<LinearOutput> => {
    let total = 0;
    for (let i = 1; i <= input.steps; i++) {
      const value = valueFor(input.seed, i);
      total += await ctx.step(`call-${i}`, ({ idempotencyKey, signal }) => mock.apply(idempotencyKey, value, signal));
    }
    return { total };
  });
}

/** What an undisturbed execution returns (invariant I4). */
export function expectedLinear(input: LinearInput): LinearOutput {
  let total = 0;
  for (let i = 1; i <= input.steps; i++) total += valueFor(input.seed, i);
  return { total };
}
