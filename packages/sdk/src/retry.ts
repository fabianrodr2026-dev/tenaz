import { parseDuration, type Duration } from "@tenaz/core";

export interface BackoffOptions {
  /** Delay before the second attempt. Defaults to 1 s. */
  readonly initial?: Duration;
  /** Each delay is this many times the previous one. Defaults to 2. */
  readonly factor?: number;
  /** Delays never grow past this. Defaults to 5 min. */
  readonly max?: Duration;
  /** Spread each delay between half and all of its value, so retries do not arrive together. Defaults to true. */
  readonly jitter?: boolean;
}

export interface RetryOptions {
  /** Attempts after the first one. Defaults to 0: a step is not retried unless asked. */
  readonly retries?: number;
  readonly backoff?: BackoffOptions;
}

export interface RetryPolicy {
  readonly maxAttempts: number;
  readonly initialMs: number;
  readonly factor: number;
  readonly maxMs: number;
  readonly jitter: boolean;
}

export function resolveRetryPolicy(options: RetryOptions | undefined): RetryPolicy {
  const retries = options?.retries ?? 0;
  if (!Number.isInteger(retries) || retries < 0) throw new TypeError("retries must be a whole number, 0 or more");
  const factor = options?.backoff?.factor ?? 2;
  if (!Number.isFinite(factor) || factor < 1) throw new TypeError("backoff.factor must be 1 or more");
  return {
    maxAttempts: retries + 1,
    initialMs: parseDuration(options?.backoff?.initial ?? 1_000),
    factor,
    maxMs: parseDuration(options?.backoff?.max ?? "5m"),
    jitter: options?.backoff?.jitter ?? true,
  };
}

/** The wait after failed attempt number `attempt` (design 3.8): min(max, initial × factor^(attempt−1)), with jitter. */
export function backoffDelay(policy: RetryPolicy, attempt: number, random: () => number = Math.random): number {
  const base = Math.min(policy.maxMs, policy.initialMs * policy.factor ** (attempt - 1));
  return policy.jitter ? base / 2 + random() * (base / 2) : base;
}
