import { randomFrom } from "@tenaz/chaos-workloads";

/**
 * - kill: hard-kill a worker process (kill -9), start a new one after `durationMs`.
 * - pause: stop a worker for `durationMs`, longer than its lease. It wakes up believing it owns its runs.
 * - restart-postgres: stop and start the database server.
 */
export type FaultKind = "kill" | "pause" | "restart-postgres";

export const FAULT_KINDS: readonly FaultKind[] = ["kill", "pause", "restart-postgres"];

export interface PlannedFault {
  readonly kind: FaultKind;
  /** When to inject it, from the start of the run. */
  readonly atMs: number;
  /** Which worker; ignored for restart-postgres. */
  readonly worker: number;
  /** Pause length, or how long a killed worker stays down. */
  readonly durationMs: number;
}

export interface PlanOptions {
  readonly durationMs: number;
  readonly workers: number;
  readonly leaseMs: number;
  readonly kinds: readonly FaultKind[];
}

/** The fault schedule for a seed. The same seed always gives the same schedule. */
export function planFaults(seed: number, options: PlanOptions): PlannedFault[] {
  if (options.kinds.length === 0) return [];
  const random = randomFrom(seed ^ 0x5eed);
  const count = Math.max(2, Math.round(options.durationMs / 1_200));
  const maxRestarts = Math.max(1, Math.floor(options.durationMs / 8_000));
  const offset = random.int(0, options.kinds.length - 1);

  const times = Array.from({ length: count }, () => Math.round(options.durationMs * (0.1 + random.next() * 0.75))).sort(
    (a, b) => a - b,
  );

  const plan: PlannedFault[] = [];
  let restarts = 0;
  times.forEach((atMs, index) => {
    let kind = options.kinds[(index + offset) % options.kinds.length]!;
    if (kind === "restart-postgres") {
      const window = atMs > options.durationMs * 0.2 && atMs < options.durationMs * 0.7;
      if (restarts >= maxRestarts || !window) {
        const others = options.kinds.filter((k) => k !== "restart-postgres");
        if (others.length === 0) return;
        kind = random.pick(others);
      } else {
        restarts++;
      }
    }
    plan.push({
      kind,
      atMs,
      worker: random.int(0, options.workers - 1),
      durationMs:
        kind === "pause"
          ? Math.round(options.leaseMs * (1.5 + random.next() * 1.5))
          : kind === "kill"
            ? random.int(100, 800)
            : 0,
    });
  });
  return plan;
}
