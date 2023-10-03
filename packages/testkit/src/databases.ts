import { randomBytes } from "node:crypto";
import pg from "pg";

/** The repository's migrations folder, the source of truth during development. */
export const repoMigrationsDir = new URL("../../../migrations/", import.meta.url);

export function databaseUrl(adminUrl: string, database: string): string {
  const url = new URL(adminUrl);
  url.pathname = `/${database}`;
  return url.toString();
}

export function uniqueDatabaseName(prefix: string): string {
  return `${prefix}_${process.pid}_${randomBytes(5).toString("hex")}`;
}

function quoteIdent(name: string): string {
  if (!/^[a-z_][a-z0-9_]*$/.test(name)) {
    throw new Error(`Unsafe database name: ${name}`);
  }
  return `"${name}"`;
}

async function withAdmin<T>(adminUrl: string, fn: (client: pg.Client) => Promise<T>): Promise<T> {
  const client = new pg.Client({ connectionString: adminUrl });
  await client.connect();
  try {
    return await fn(client);
  } finally {
    await client.end();
  }
}

/** Creates a database, copied from `template` when given, and returns its name. */
export async function createDatabase(
  adminUrl: string,
  options: { name?: string; template?: string } = {},
): Promise<string> {
  const name = options.name ?? uniqueDatabaseName("tenaz_test");
  const template = options.template ? ` template ${quoteIdent(options.template)}` : "";
  await withAdmin(adminUrl, (client) => client.query(`create database ${quoteIdent(name)}${template}`));
  return name;
}

export async function dropDatabase(adminUrl: string, name: string): Promise<void> {
  await withAdmin(adminUrl, (client) => client.query(`drop database if exists ${quoteIdent(name)} with (force)`));
}
