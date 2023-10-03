import { createHash } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import type { ClientBase } from "pg";

export interface Migration {
  /** Four digits, e.g. "0001". Versions apply in ascending order. */
  readonly version: string;
  readonly name: string;
  readonly sql: string;
  /** SHA-256 of the SQL with LF line endings. An applied migration must never change. */
  readonly checksum: string;
}

export interface MigrateOptions {
  /** Folder of `0001_name.sql` files. Defaults to the SQL shipped with this package. */
  readonly dir?: string | URL;
  /** Use these migrations instead of reading a folder. */
  readonly migrations?: readonly Migration[];
}

export interface MigrateResult {
  /** Versions applied by this call, in order. */
  readonly applied: string[];
  /** The newest version in the database after this call. */
  readonly current: string | undefined;
}

/** Records applied versions. Lives outside the tenaz schema so it can exist before it. */
export const MIGRATIONS_TABLE = "public.tenaz_migrations";

/** Transaction-level advisory lock, so it is safe behind a transaction-pooling proxy. */
const MIGRATION_LOCK_KEY = 7_165_432_001;

const FILE_PATTERN = /^(\d{4})_([a-z0-9_]+)\.sql$/;

export const packagedMigrationsDir = new URL("../sql/", import.meta.url);

export function checksumOf(sql: string): string {
  return createHash("sha256").update(sql).digest("hex");
}

export function loadMigrations(dir: string | URL = packagedMigrationsDir): Migration[] {
  const path = typeof dir === "string" ? dir : fileURLToPath(dir);
  const files = readdirSync(path)
    .filter((file) => file.endsWith(".sql"))
    .sort();

  const migrations: Migration[] = [];
  const seen = new Set<string>();
  for (const file of files) {
    const match = FILE_PATTERN.exec(file);
    if (!match) {
      throw new Error(`Migration file names must look like 0001_name.sql: ${file}`);
    }
    const [, version, name] = match as unknown as [string, string, string];
    if (seen.has(version)) {
      throw new Error(`Two migration files have version ${version}`);
    }
    seen.add(version);
    const sql = readFileSync(join(path, file), "utf8").replace(/\r\n/g, "\n");
    migrations.push({ version, name, sql, checksum: checksumOf(sql) });
  }
  return migrations;
}

/**
 * Applies every pending migration in one transaction on the given connected client.
 * Concurrent callers wait on an advisory lock; the second one finds nothing left to do.
 */
export async function migrate(client: ClientBase, options: MigrateOptions = {}): Promise<MigrateResult> {
  const migrations = options.migrations ?? loadMigrations(options.dir);
  if (migrations.length === 0) {
    throw new Error(`No migrations found in ${String(options.dir ?? packagedMigrationsDir)}`);
  }

  await client.query("begin");
  try {
    await client.query("select pg_advisory_xact_lock($1)", [MIGRATION_LOCK_KEY]);
    await client.query(`
      create table if not exists ${MIGRATIONS_TABLE} (
        version    text primary key,
        name       text not null,
        checksum   text not null,
        applied_at timestamptz not null default now()
      )`);

    const { rows } = await client.query<{ version: string; checksum: string }>(
      `select version, checksum from ${MIGRATIONS_TABLE} order by version`,
    );
    const known = new Map(migrations.map((m) => [m.version, m]));
    const applied = new Map(rows.map((r) => [r.version, r.checksum]));

    for (const version of applied.keys()) {
      if (!known.has(version)) {
        throw new Error(`The database has migration ${version}, which is newer than this code knows`);
      }
    }

    const appliedNow: string[] = [];
    for (const migration of migrations) {
      const checksum = applied.get(migration.version);
      if (checksum !== undefined) {
        if (checksum !== migration.checksum) {
          throw new Error(`Migration ${migration.version} (${migration.name}) was changed after it was applied`);
        }
        continue;
      }
      await client.query(migration.sql);
      await client.query(`insert into ${MIGRATIONS_TABLE} (version, name, checksum) values ($1, $2, $3)`, [
        migration.version,
        migration.name,
        migration.checksum,
      ]);
      appliedNow.push(migration.version);
    }

    await client.query("commit");
    return { applied: appliedNow, current: migrations.at(-1)?.version };
  } catch (error) {
    await client.query("rollback").catch(() => {});
    throw error;
  }
}
