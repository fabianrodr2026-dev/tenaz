import { createDatabase, databaseUrl, dropDatabase, repoMigrationsDir, useTestDatabase } from "@tenaz/testkit";
import pg from "pg";
import { describe, expect, inject, it } from "vitest";
import { loadMigrations, migrate, type Migration } from "../../src/index.ts";

const db = useTestDatabase({ empty: true });

async function withClient<T>(url: string, fn: (client: pg.Client) => Promise<T>): Promise<T> {
  const client = new pg.Client({ connectionString: url });
  await client.connect();
  try {
    return await fn(client);
  } finally {
    await client.end();
  }
}

async function withEmptyDatabase<T>(fn: (url: string) => Promise<T>): Promise<T> {
  const adminUrl = inject("tenazAdminUrl");
  const name = await createDatabase(adminUrl);
  try {
    return await fn(databaseUrl(adminUrl, name));
  } finally {
    await dropDatabase(adminUrl, name);
  }
}

describe("migrate", () => {
  it("creates the tenaz schema on an empty database and records each version", async () => {
    const result = await withClient(db.url, (client) => migrate(client, { dir: repoMigrationsDir }));
    expect(result.applied[0]).toBe("0001");

    const tables = await db.pool.query<{ table_name: string }>(
      "select table_name from information_schema.tables where table_schema = 'tenaz' order by table_name",
    );
    expect(tables.rows.map((r) => r.table_name)).toEqual(
      expect.arrayContaining(["history", "runs", "schedules", "signals", "step_attempts", "steps", "tenants"]),
    );

    const recorded = await db.pool.query<{ version: string }>("select version from public.tenaz_migrations order by version");
    expect(recorded.rows.map((r) => r.version)).toEqual(result.applied);
  });

  it("applies nothing the second time", async () => {
    const result = await withClient(db.url, (client) => migrate(client, { dir: repoMigrationsDir }));
    expect(result.applied).toEqual([]);
    expect(result.current).toBe(loadMigrations(repoMigrationsDir).at(-1)?.version);
  });

  it("is safe when several processes migrate the same database at once", async () => {
    await withEmptyDatabase(async (url) => {
      const results = await Promise.all(
        [1, 2, 3, 4].map(() => withClient(url, (client) => migrate(client, { dir: repoMigrationsDir }))),
      );
      const appliedTotal = results.flatMap((r) => r.applied);
      expect(appliedTotal).toEqual(loadMigrations(repoMigrationsDir).map((m) => m.version));
    });
  });

  it("refuses to run when an applied migration file was changed", async () => {
    const original = loadMigrations(repoMigrationsDir);
    const edited: Migration[] = original.map((m, i) => (i === 0 ? { ...m, checksum: "edited" } : m));
    await expect(withClient(db.url, (client) => migrate(client, { migrations: edited }))).rejects.toThrow(
      /0001 .*changed/,
    );
  });

  it("refuses to run when the database has a version this code does not know", async () => {
    await withEmptyDatabase(async (url) => {
      await withClient(url, (client) => migrate(client, { dir: repoMigrationsDir }));
      await withClient(url, (client) =>
        client.query("insert into public.tenaz_migrations (version, name, checksum) values ('9999', 'future', 'x')"),
      );
      await expect(withClient(url, (client) => migrate(client, { dir: repoMigrationsDir }))).rejects.toThrow(
        /9999.*newer/,
      );
    });
  });

  it("rolls back every migration in the batch when one fails", async () => {
    await withEmptyDatabase(async (url) => {
      const migrations: Migration[] = [
        ...loadMigrations(repoMigrationsDir),
        { version: "9001", name: "broken", sql: "select * from no_such_table;", checksum: "b" },
      ];
      await expect(withClient(url, (client) => migrate(client, { migrations }))).rejects.toThrow(/no_such_table/);
      const schema = await withClient(url, (client) =>
        client.query("select 1 from information_schema.schemata where schema_name = 'tenaz'"),
      );
      expect(schema.rowCount).toBe(0);
    });
  });
});
