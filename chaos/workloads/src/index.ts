import type { Workflow } from "@tenaz/sdk";
import { createLinearWorkflow, expectedLinear, type LinearInput } from "./linear.ts";
import { expectedSignal, signalWorkflow, type SignalInput } from "./signalled.ts";
import { expectedSleepy, sleepyWorkflow, type SleepyInput } from "./sleepy.ts";
import { expectedTransfer, transferWorkflow, type TransferInput } from "./transfer.ts";

export { createLinearWorkflow, expectedLinear, type LinearInput, type LinearOutput } from "./linear.ts";
export { mockClient, startRecordingMock, type Delivery, type RecordingMock, type RecordingMockOptions } from "./mock.ts";
export { randomFrom, valueFor, type Random } from "./random.ts";
export { expectedSignal, signalWorkflow, type SignalInput, type SignalOutput } from "./signalled.ts";
export { expectedSleepy, sleepyWorkflow, type SleepyInput, type SleepyOutput } from "./sleepy.ts";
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
  return { workflows: [createLinearWorkflow(options.mockUrl), transferWorkflow, sleepyWorkflow, signalWorkflow] };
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
    default:
      return undefined;
  }
}
