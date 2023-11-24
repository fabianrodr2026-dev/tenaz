import type { PoolClient } from "pg";
import { encodeText } from "./codec.ts";
import type { Queryable } from "./db.ts";
import { TenazError } from "./errors.ts";
import { sql } from "./sql.ts";
import { checkpoint } from "./steps.ts";

/** The SQL handle a ctx.tx step receives. It runs inside Tenaz's transaction. */
export type TxClient = Queryable;

export interface Connectable {
  connect(): Promise<PoolClient>;
}

export function canConnect(db: Queryable): db is Queryable & Connectable {
  return typeof (db as Partial<Connectable>).connect === "function";
}

export type TxOutcome =
  | { readonly kind: "committed"; readonly encodedOutput: unknown }
  | { readonly kind: "lease_lost" }
  /** The step's own code or SQL failed, or its result cannot be stored. Everything was rolled back. */
  | { readonly kind: "failed"; readonly error: unknown };

export interface TransactionalStepParams {
  readonly runId: string;
  readonly fencingToken: bigint;
  readonly seq: number;
  readonly name: string;
  readonly workerId?: string | null;
}

const ENDS_TRANSACTION =
  /^\s*(begin|start\s+transaction|commit|end|abort|prepare\s+transaction|rollback(?!\s+(?:work\s+|transaction\s+)?to\b))\b/i;

/**
 * A transactional step (design 3.5): lock the run row with the token check, run the step's SQL, save the
 * checkpoint, commit. Either all of it happens or none of it, so the step's effects happen exactly once.
 * Errors from Tenaz's own statements are thrown; failures of the step's code come back as "failed".
 */
export async function runTransactionalStep<T>(
  pool: Connectable,
  params: TransactionalStepParams,
  fn: (sql: TxClient) => T | Promise<T>,
): Promise<TxOutcome> {
  const client = await pool.connect();
  let broken: Error | undefined;
  const onError = (error: Error) => {
    broken = error;
  };
  client.on("error", onError);

  try {
    await client.query("begin");
    const guard = await client.query(sql("tx_guard"), [params.runId, params.fencingToken]);
    if (guard.rowCount === 0) {
      await client.query("rollback");
      return { kind: "lease_lost" };
    }

    let open = true;
    const handle: TxClient = {
      query: (text, values) => {
        if (!open) return Promise.reject(new TenazError("This transaction is over: its ctx.tx step has finished"));
        if (ENDS_TRANSACTION.test(text)) {
          return Promise.reject(
            new TypeError("ctx.tx runs inside Tenaz's transaction; do not begin, commit or roll back in it (savepoints are fine)"),
          );
        }
        return client.query(text, values);
      },
    };

    let output: T;
    try {
      output = await fn(handle);
      encodeText(output); // a result that cannot be stored fails the step, before anything is committed
    } catch (error) {
      open = false;
      await client.query("rollback");
      return { kind: "failed", error };
    }
    open = false;

    const written = await checkpoint(client, { ...params, kind: "tx", status: "completed", output });
    if (!written) {
      await client.query("rollback");
      return { kind: "lease_lost" };
    }
    await client.query("commit");
    return { kind: "committed", encodedOutput: written.encodedOutput };
  } catch (error) {
    broken ??= error instanceof Error ? error : new Error(String(error));
    await client.query("rollback").catch(() => {});
    throw error;
  } finally {
    client.removeListener("error", onError);
    client.release(broken);
  }
}
