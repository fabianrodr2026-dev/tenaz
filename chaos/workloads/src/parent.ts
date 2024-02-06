import { defineWorkflow, type Workflow } from "@tenaz/sdk";
import { expectedLinear, type LinearInput, type LinearOutput } from "./linear.ts";

export interface ParentOutput {
  readonly childTotal: number;
}

/** Starts a linear run as its child and returns the child's total (a replay never starts a second child). */
export function createParentWorkflow(linear: Workflow<LinearInput, LinearOutput>) {
  return defineWorkflow({ name: "chaos.parent", version: "1" }, async (ctx, input: LinearInput): Promise<ParentOutput> => {
    const result = await ctx.child("kid", linear, input);
    return { childTotal: result.total };
  });
}

export function expectedParent(input: LinearInput): ParentOutput {
  return { childTotal: expectedLinear(input).total };
}
