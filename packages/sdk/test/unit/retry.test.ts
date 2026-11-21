import { describe, expect, it } from "vitest";
import { backoffDelay, resolveRetryPolicy } from "../../src/retry.ts";

describe("resolveRetryPolicy", () => {
  it("does not retry unless asked", () => {
    expect(resolveRetryPolicy(undefined)).toEqual({ maxAttempts: 1, initialMs: 1_000, factor: 2, maxMs: 300_000, jitter: true });
  });

  it("reads retries and a backoff with durations", () => {
    expect(resolveRetryPolicy({ retries: 8, backoff: { initial: "2s", factor: 3, max: "5m", jitter: false } })).toEqual({
      maxAttempts: 9,
      initialMs: 2_000,
      factor: 3,
      maxMs: 300_000,
      jitter: false,
    });
  });

  it("rejects nonsense", () => {
    expect(() => resolveRetryPolicy({ retries: -1 })).toThrow(TypeError);
    expect(() => resolveRetryPolicy({ retries: 1.5 })).toThrow(TypeError);
    expect(() => resolveRetryPolicy({ retries: 1, backoff: { factor: 0.5 } })).toThrow(TypeError);
  });
});

describe("backoffDelay", () => {
  const policy = resolveRetryPolicy({ retries: 10, backoff: { initial: 100, factor: 2, max: 1_000, jitter: false } });

  it("grows by the factor and stops at the maximum", () => {
    expect([1, 2, 3, 4, 5, 6].map((attempt) => backoffDelay(policy, attempt))).toEqual([100, 200, 400, 800, 1_000, 1_000]);
  });

  it("with jitter, stays between half and all of the computed delay", () => {
    const jittered = { ...policy, jitter: true };
    for (let i = 0; i < 200; i++) {
      const delay = backoffDelay(jittered, 3, Math.random);
      expect(delay).toBeGreaterThanOrEqual(200);
      expect(delay).toBeLessThanOrEqual(400);
    }
    expect(backoffDelay(jittered, 3, () => 0)).toBe(200);
    expect(backoffDelay(jittered, 3, () => 0.999999)).toBeCloseTo(400, 0);
  });
});
