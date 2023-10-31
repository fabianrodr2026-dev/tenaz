import { describe, expect, it } from "vitest";
import { consoleLogger, defineWorkflow, WorkflowRegistry } from "../../src/index.ts";

describe("defineWorkflow", () => {
  it("keeps the name and version and calls the function", async () => {
    const wf = defineWorkflow({ name: "orders.ship", version: "3" }, (_ctx, input: { id: number }) => input.id * 2);
    expect(wf).toMatchObject({ name: "orders.ship", version: "3" });
    expect(Object.isFrozen(wf)).toBe(true);
    await expect(wf.run({} as never, { id: 21 })).resolves.toBe(42);
  });

  it("turns a synchronous throw into a rejected promise", async () => {
    const wf = defineWorkflow({ name: "x", version: "1" }, () => {
      throw new Error("sync");
    });
    await expect(wf.run({} as never, undefined as never)).rejects.toThrow("sync");
  });

  it("rejects an empty name or version", () => {
    expect(() => defineWorkflow({ name: "", version: "1" }, () => 1)).toThrow(TypeError);
    expect(() => defineWorkflow({ name: "x", version: " " }, () => 1)).toThrow(TypeError);
  });
});

describe("WorkflowRegistry", () => {
  const a1 = defineWorkflow({ name: "a", version: "1" }, () => 1);
  const a2 = defineWorkflow({ name: "a", version: "2" }, () => 2);

  it("finds workflows by name and exact version", () => {
    const registry = new WorkflowRegistry([a1, a2]);
    expect(registry.get("a", "2")).toBe(a2);
    expect(registry.get("a", "3")).toBeUndefined();
    expect(registry.refs()).toEqual([
      { name: "a", version: "1" },
      { name: "a", version: "2" },
    ]);
  });

  it("refuses the same name and version twice", () => {
    expect(() => new WorkflowRegistry([a1, defineWorkflow({ name: "a", version: "1" }, () => 3)])).toThrow(/a@1/);
  });
});

describe("consoleLogger", () => {
  it("writes JSON lines at or above its level", () => {
    const lines: string[] = [];
    const logger = consoleLogger("warn", (line) => lines.push(line));
    logger.info("hidden");
    logger.warn("shown", { runId: "r1" });
    expect(lines).toHaveLength(1);
    expect(JSON.parse(lines[0]!)).toMatchObject({ level: "warn", msg: "shown", runId: "r1" });
  });
});
