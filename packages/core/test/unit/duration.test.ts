import { describe, expect, it } from "vitest";
import { parseDuration } from "../../src/index.ts";

describe("parseDuration", () => {
  it.each([
    [250, 250],
    ["250ms", 250],
    ["2s", 2_000],
    ["1.5s", 1_500],
    ["5m", 300_000],
    ["2h", 7_200_000],
    ["1d", 86_400_000],
    [" 3 s ", 3_000],
    [0, 0],
  ])("reads %j as %d ms", (input, ms) => {
    expect(parseDuration(input)).toBe(ms);
  });

  it.each([["-1s"], ["soon"], ["5 minutes"], [Number.NaN], [-5], [Number.POSITIVE_INFINITY], [""]])("rejects %j", (input) => {
    expect(() => parseDuration(input)).toThrow(TypeError);
  });
});
