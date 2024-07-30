import type { ClientConfig } from "pg";

/**
 * Limits on the engine's database sessions (design 7.1). One long or forgotten transaction anywhere stops
 * PostgreSQL cleaning up dead rows, and the queue slowly gets slower. These end such sessions instead.
 */
export interface EngineTimeouts {
  /** Longest single statement. Defaults to 60 s. */
  readonly statementMs?: number;
  /** Longest a transaction may sit idle between statements. Defaults to 30 s. */
  readonly idleInTransactionMs?: number;
  /** Longest a whole transaction, e.g. a ctx.tx step, may take (PostgreSQL 17 and later). Defaults to 2 min. */
  readonly transactionMs?: number;
}

export const DEFAULT_TIMEOUTS: Required<EngineTimeouts> = Object.freeze({
  statementMs: 60_000,
  idleInTransactionMs: 30_000,
  transactionMs: 120_000,
});

/** pg connection settings that apply the timeouts. Spread them into your own pg.Pool config. */
export function engineTimeoutConfig(
  timeouts: EngineTimeouts = {},
): Pick<ClientConfig, "statement_timeout" | "idle_in_transaction_session_timeout" | "options"> {
  const settings = { ...DEFAULT_TIMEOUTS, ...timeouts };
  for (const [name, value] of Object.entries(settings)) {
    if (!Number.isInteger(value) || value <= 0) throw new TypeError(`timeouts.${name} must be a positive number of ms`);
  }
  return {
    statement_timeout: settings.statementMs,
    idle_in_transaction_session_timeout: settings.idleInTransactionMs,
    options: `-c transaction_timeout=${settings.transactionMs}`,
  };
}
