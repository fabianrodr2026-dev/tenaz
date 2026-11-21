import pg from "pg";
import { afterAll, beforeAll, inject } from "vitest";
import { createDatabase, databaseUrl, dropDatabase } from "./databases.ts";
import "./provided.ts";

export { createDatabase, databaseUrl, dropDatabase, repoMigrationsDir, uniqueDatabaseName } from "./databases.ts";

export interface TestDatabase {
  readonly name: string;
  readonly url: string;
  readonly pool: pg.Pool;
}

export interface UseTestDatabaseOptions {
  /** Start from an empty database instead of one with the tenaz schema. */
  readonly empty?: boolean;
  readonly poolSize?: number;
}

/**
 * Gives the current test file its own database for the whole file.
 * Read the returned properties inside tests or hooks, not at module load.
 */
export function useTestDatabase(options: UseTestDatabaseOptions = {}): TestDatabase {
  let current: TestDatabase | undefined;

  beforeAll(async () => {
    const adminUrl = inject("tenazAdminUrl");
    const template = options.empty ? undefined : inject("tenazTemplateDatabase");
    const name = await createDatabase(adminUrl, template ? { template } : {});
    const url = databaseUrl(adminUrl, name);
    const pool = new pg.Pool({ connectionString: url, max: options.poolSize ?? 8 });
    pool.on("error", () => {});
    current = { name, url, pool };
  });

  afterAll(async () => {
    if (!current) return;
    await current.pool.end();
    await dropDatabase(inject("tenazAdminUrl"), current.name);
  });

  const get = (): TestDatabase => {
    if (!current) throw new Error("useTestDatabase() values are only ready inside tests and hooks");
    return current;
  };

  return {
    get name() {
      return get().name;
    },
    get url() {
      return get().url;
    },
    get pool() {
      return get().pool;
    },
  };
}

/** Runs `fn` against a fresh copy of the template database, then drops it. For tests that read a whole database. */
export async function withDatabase<T>(fn: (database: TestDatabase) => Promise<T>): Promise<T> {
  const adminUrl = inject("tenazAdminUrl");
  const name = await createDatabase(adminUrl, { template: inject("tenazTemplateDatabase") });
  const url = databaseUrl(adminUrl, name);
  const pool = new pg.Pool({ connectionString: url, max: 8 });
  pool.on("error", () => {});
  try {
    return await fn({ name, url, pool });
  } finally {
    await pool.end();
    await dropDatabase(adminUrl, name);
  }
}

/** Polls `check` until it returns a value other than undefined, or fails after `timeoutMs`. */
export async function waitFor<T>(
  check: () => Promise<T | undefined> | T | undefined,
  { timeoutMs = 10_000, intervalMs = 25, what = "condition" }: { timeoutMs?: number; intervalMs?: number; what?: string } = {},
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check();
    if (value !== undefined) return value;
    if (Date.now() > deadline) throw new Error(`Timed out after ${timeoutMs} ms waiting for ${what}`);
    await new Promise((resolve) => setTimeout(resolve, intervalMs));
  }
}
