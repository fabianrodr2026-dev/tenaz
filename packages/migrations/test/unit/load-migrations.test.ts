import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { loadMigrations } from "../../src/index.ts";

const repoMigrations = new URL("../../../../migrations/", import.meta.url);

describe("loadMigrations", () => {
  const dirs: string[] = [];
  const makeDir = (files: Record<string, string>): string => {
    const dir = mkdtempSync(join(tmpdir(), "tenaz-migrations-"));
    dirs.push(dir);
    for (const [name, body] of Object.entries(files)) writeFileSync(join(dir, name), body);
    return dir;
  };

  afterEach(() => {
    for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
  });

  it("loads the repository's migrations in order, starting with the schema", () => {
    const migrations = loadMigrations(repoMigrations);
    expect(migrations.length).toBeGreaterThanOrEqual(1);
    expect(migrations[0]).toMatchObject({ version: "0001", name: "tenaz_schema" });
    expect(migrations[0]?.sql).toContain("create schema tenaz;");
    const versions = migrations.map((m) => m.version);
    expect(versions).toEqual([...versions].sort());
  });

  it("sorts by version and ignores files that are not SQL", () => {
    const dir = makeDir({
      "0002_second.sql": "select 2;",
      "0001_first.sql": "select 1;",
      ".gitkeep": "",
      "notes.txt": "not a migration",
    });
    expect(loadMigrations(dir).map((m) => `${m.version}_${m.name}`)).toEqual(["0001_first", "0002_second"]);
  });

  it("rejects SQL files with names that do not follow 0001_name.sql", () => {
    const dir = makeDir({ "1_bad.sql": "select 1;" });
    expect(() => loadMigrations(dir)).toThrow(/0001_name\.sql/);
  });

  it("rejects two files with the same version", () => {
    const dir = makeDir({ "0001_a.sql": "select 1;", "0001_b.sql": "select 2;" });
    expect(() => loadMigrations(dir)).toThrow(/version 0001/);
  });

  it("gives the same checksum for CRLF and LF line endings", () => {
    const lf = makeDir({ "0001_x.sql": "select 1;\nselect 2;\n" });
    const crlf = makeDir({ "0001_x.sql": "select 1;\r\nselect 2;\r\n" });
    expect(loadMigrations(crlf)[0]?.checksum).toBe(loadMigrations(lf)[0]?.checksum);
  });

  it("returns nothing for a folder without migrations", () => {
    const dir = makeDir({ ".gitkeep": "" });
    expect(loadMigrations(dir)).toEqual([]);
  });
});
