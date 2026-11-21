import type { Workflow } from "@tenaz/sdk";
import { cancellableWorkflow, EXPECT_CANCELLED } from "./cancellable.ts";
import { createLinearWorkflow, expectedLinear, type LinearInput } from "./linear.ts";
import { createParentWorkflow, expectedParent } from "./parent.ts";
import { expectedSignal, signalWorkflow, type SignalInput } from "./signalled.ts";
import { expectedSleepy, sleepyWorkflow, type SleepyInput } from "./sleepy.ts";
import { expectedTick, tickWorkflow, type TickInput } from "./tick.ts";
import { expectedTransfer, transferWorkflow, type TransferInput } from "./transfer.ts";

export { cancellableWorkflow, EXPECT_CANCELLED, type CancellableInput } from "./cancellable.ts";
export { createLinearWorkflow, expectedLinear, LINEAR_RETRY, type LinearInput, type LinearOutput } from "./linear.ts";
export { createParentWorkflow, expectedParent, type ParentOutput } from "./parent.ts";
export { mockClient, startRecordingMock, type Delivery, type RecordingMock, type RecordingMockOptions } from "./mock.ts";
export { randomFrom, valueFor, type Random } from "./random.ts";
export { expectedSignal, signalWorkflow, type SignalInput, type SignalOutput } from "./signalled.ts";
export { expectedSleepy, sleepyWorkflow, type SleepyInput, type SleepyOutput } from "./sleepy.ts";
export { expectedTick, tickWorkflow, type TickInput } from "./tick.ts";
export {
  ACCOUNTS,
  CHAOS_SCHEMA_SQL,
  expectedTransfer,
  INITIAL_BALANCE,
  transferWorkflow,
  type TransferInput,
  type TransferOutput,
} from "./transfer.ts";

export interface Workloads {
  readonly workflows: Workflow<never, unknown>[];
}

/** Every chaos workflow, wired to the recording mock at `mockUrl`. The transfer workload needs CHAOS_SCHEMA_SQL. */
export function createWorkloads(options: { readonly mockUrl: string }): Workloads {
  const linear = createLinearWorkflow(options.mockUrl);
  return { workflows: [linear, transferWorkflow, sleepyWorkflow, signalWorkflow, createParentWorkflow(linear), cancellableWorkflow, tickWorkflow] };
}

/** The output an undisturbed execution produces, or undefined for workflows without a reference. */
export function expectedOutput(workflowName: string, input: unknown): unknown {
  switch (workflowName) {
    case "chaos.linear":
      return expectedLinear(input as LinearInput);
    case "chaos.transfer":
      return expectedTransfer(input as TransferInput);
    case "chaos.sleepy":
      return expectedSleepy(input as SleepyInput);
    case "chaos.signal":
      return expectedSignal(input as SignalInput);
    case "chaos.parent":
      return expectedParent(input as LinearInput);
    case "chaos.cancellable":
      return EXPECT_CANCELLED;
    case "chaos.tick":
      return expectedTick(input as TickInput);
    default:
      return undefined;
  }
}
