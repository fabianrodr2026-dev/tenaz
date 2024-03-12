import { defineWorkflow } from "@tenaz/sdk";

export interface TickInput {
  readonly n: number;
}

/** Started by a cron schedule every second during a chaos run (invariant I8: one run per slot). */
export const tickWorkflow = defineWorkflow({ name: "chaos.tick", version: "1" }, async (ctx, input: TickInput) => ({
  n: await ctx.step("count", () => input.n),
}));

export function expectedTick(input: TickInput): { n: number } {
  return { n: input.n };
}
