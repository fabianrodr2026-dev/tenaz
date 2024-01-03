import { defineWorkflow } from "@tenaz/sdk";

export interface SignalInput {
  /** The harness sends a "go" signal with this value. */
  readonly value: number;
}

export interface SignalOutput {
  readonly got: number | null;
}

/** Waits for a "go" signal (invariant I7: each signal is consumed once, and no wake-up is lost). */
export const signalWorkflow = defineWorkflow(
  { name: "chaos.signal", version: "1" },
  async (ctx, _input: SignalInput): Promise<SignalOutput> => {
    const payload = await ctx.waitForEvent<{ value: number }>("go", { timeout: "2m" });
    return { got: payload?.value ?? null };
  },
);

export function expectedSignal(input: SignalInput): SignalOutput {
  return { got: input.value };
}
