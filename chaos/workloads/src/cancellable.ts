import { defineWorkflow } from "@tenaz/sdk";

export interface CancellableInput {
  readonly id: number;
}

/** The output expectedOutput() returns for runs that must end cancelled (the harness always cancels them). */
export const EXPECT_CANCELLED = Object.freeze({ expect: "cancelled" });

/**
 * A saga that reserves, then sleeps until the harness cancels it; the saga releases what was reserved.
 * The checker requires the run to end cancelled, with "release" saved exactly when "reserve" was.
 */
export const cancellableWorkflow = defineWorkflow({ name: "chaos.cancellable", version: "1" }, async (ctx, input: CancellableInput) =>
  ctx.saga(async (saga) => {
    await ctx.step("reserve", () => input.id);
    saga.add("release", () => input.id);
    await ctx.sleep("hold", "10m");
    return "not cancelled";
  }),
);
