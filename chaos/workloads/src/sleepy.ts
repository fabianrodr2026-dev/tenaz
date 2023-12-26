import { defineWorkflow } from "@tenaz/sdk";

export interface SleepyInput {
  readonly value: number;
  readonly napMs: number;
}

export interface SleepyOutput {
  readonly value: number;
}

/** A step, a durable sleep, another step (invariant I9: the timer never fires early). */
export const sleepyWorkflow = defineWorkflow(
  { name: "chaos.sleepy", version: "1" },
  async (ctx, input: SleepyInput): Promise<SleepyOutput> => {
    const before = await ctx.step("before", () => input.value);
    await ctx.sleep("nap", input.napMs);
    const after = await ctx.step("after", () => before * 2);
    return { value: before + after };
  },
);

export function expectedSleepy(input: SleepyInput): SleepyOutput {
  return { value: input.value * 3 };
}
