import type { Workflow } from "@tenaz/sdk";
import { createLinearWorkflow, expectedLinear, type LinearInput } from "./linear.ts";

export { createLinearWorkflow, expectedLinear, type LinearInput, type LinearOutput } from "./linear.ts";
export { mockClient, startRecordingMock, type Delivery, type RecordingMock, type RecordingMockOptions } from "./mock.ts";
export { randomFrom, valueFor, type Random } from "./random.ts";

export interface Workloads {
  readonly workflows: Workflow<never, unknown>[];
}

/** Every chaos workflow, wired to the recording mock at `mockUrl`. */
export function createWorkloads(options: { readonly mockUrl: string }): Workloads {
  return { workflows: [createLinearWorkflow(options.mockUrl)] };
}

/** The output an undisturbed execution produces, or undefined for workflows without a reference. */
export function expectedOutput(workflowName: string, input: unknown): unknown {
  switch (workflowName) {
    case "chaos.linear":
      return expectedLinear(input as LinearInput);
    default:
      return undefined;
  }
}
