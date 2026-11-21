/** Milliseconds, or text like "500ms", "2s", "5m", "1h", "1d". */
export type Duration = number | string;

const UNIT_MS: Record<string, number> = { ms: 1, s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 };

export function parseDuration(value: Duration): number {
  if (typeof value === "number") {
    if (!Number.isFinite(value) || value < 0) throw new TypeError(`A duration must be a non-negative number of ms, not ${value}`);
    return value;
  }
  const match = /^\s*(\d+(?:\.\d+)?)\s*(ms|s|m|h|d)\s*$/.exec(value);
  if (!match) throw new TypeError(`Not a duration: ${JSON.stringify(value)}. Use ms or text like "2s", "5m"`);
  return Math.round(Number(match[1]) * UNIT_MS[match[2]!]!);
}
