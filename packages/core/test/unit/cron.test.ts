import { describe, expect, it } from "vitest";
import { nextFireAfter } from "../../src/index.ts";

describe("nextFireAfter", () => {
  it("finds the next slot strictly after a time", () => {
    const after = new Date("2024-03-12T10:00:00Z");
    expect(nextFireAfter("*/15 * * * *", "UTC", after).toISOString()).toBe("2024-03-12T10:15:00.000Z");
    expect(nextFireAfter("*/15 * * * *", "UTC", new Date("2024-03-12T10:07:30Z")).toISOString()).toBe("2024-03-12T10:15:00.000Z");
  });

  it("reads the pattern in the schedule's time zone", () => {
    // 09:00 in Bogota is 14:00 UTC all year (no daylight saving there).
    expect(nextFireAfter("0 9 * * *", "America/Bogota", new Date("2024-03-12T00:00:00Z")).toISOString()).toBe("2024-03-12T14:00:00.000Z");
    // 09:00 in New York is 13:00 UTC in summer and 14:00 UTC in winter.
    expect(nextFireAfter("0 9 * * *", "America/New_York", new Date("2024-07-01T00:00:00Z")).toISOString()).toBe("2024-07-01T13:00:00.000Z");
    expect(nextFireAfter("0 9 * * *", "America/New_York", new Date("2024-01-10T00:00:00Z")).toISOString()).toBe("2024-01-10T14:00:00.000Z");
  });

  it("supports a seconds field", () => {
    expect(nextFireAfter("*/5 * * * * *", "UTC", new Date("2024-03-12T10:00:01Z")).toISOString()).toBe("2024-03-12T10:00:05.000Z");
  });

  it("rejects a pattern or time zone it cannot read", () => {
    expect(() => nextFireAfter("every day", "UTC", new Date())).toThrow(TypeError);
    expect(() => nextFireAfter("0 9 * * *", "Mars/Olympus", new Date())).toThrow(TypeError);
  });
});
