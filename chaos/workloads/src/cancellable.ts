import { CancelledError, defineWorkflow } from "@tenaz/sdk";

export interface CancellableInput {
  readonly id: number;
}

/** The output expectedOutput() returns for runs that must end cancelled (the harness always cancels them). */
export const EXPECT_CANCELLED = Object.freeze({ expect: "cancelled" });

/**
 * Reserves, then sleeps until the harness cancels it, and releases what it reserved. The checker requires the
 * run to end cancelled, with "release" saved exactly when "reserve" was.
 */
export const cancellableWorkflow = defineWorkflow({ name: "chaos.cancellable", version: "1" }, async (ctx, input: CancellableInput) => {
  let reserved = false;
  try {
    await ctx.step("reserve", () => input.id);
    reserved = true;
    await ctx.sleep("hold", "10m");
    return "not cancelled";
  } catch (error) {
    if (!(error instanceof CancelledError)) throw error;
    if (reserved) await ctx.step("release", () => input.id);
    throw error;
  }
});
