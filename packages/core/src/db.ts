import type { PoolClient, QueryResult, QueryResultRow } from "pg";

/** Anything that runs a query: a pg Pool, a pooled client or a plain Client. */
export interface Queryable {
  query<R extends QueryResultRow = QueryResultRow>(text: string, values?: unknown[]): Promise<QueryResult<R>>;
}

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export function isUuid(value: string): boolean {
  return UUID.test(value);
}

export function requireName(value: string, what: string): void {
  if (typeof value !== "string" || value.trim() === "") {
    throw new TypeError(`${what} must be a non-empty string`);
  }
}

/** pg returns bigint columns as strings. Fencing tokens stay exact as bigint. */
export function toBigInt(value: unknown): bigint {
  if (typeof value === "bigint") return value;
  if (typeof value === "string" || typeof value === "number") return BigInt(value);
  throw new TypeError(`Expected a bigint column, got ${typeof value}`);
}

/** A pool that can hand out one connection for a multi-statement transaction. */
export interface Connectable {
  connect(): Promise<PoolClient>;
}

export function canConnect(db: Queryable): db is Queryable & Connectable {
  return typeof (db as Partial<Connectable>).connect === "function";
}

/**
 * Runs `fn` in one transaction on its own connection: commit when it returns, roll back when it throws.
 * A connection that broke on the way is discarded instead of going back to the pool.
 */
export async function inTransaction<T>(pool: Connectable, fn: (client: PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  let broken: Error | undefined;
  const onError = (error: Error) => {
    broken = error;
  };
  client.on("error", onError);
  try {
    await client.query("begin");
    const result = await fn(client);
    await client.query("commit");
    return result;
  } catch (error) {
    await client.query("rollback").catch((rollbackError: unknown) => {
      broken ??= rollbackError instanceof Error ? rollbackError : new Error(String(rollbackError));
    });
    throw error;
  } finally {
    client.removeListener("error", onError);
    client.release(broken);
  }
}
