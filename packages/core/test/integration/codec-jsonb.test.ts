import { useTestDatabase } from "@tenaz/testkit";
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { decode, encodeText } from "../../src/index.ts";
import { assertSameValue, storableValue } from "../arbitraries.ts";

const db = useTestDatabase();

describe("codec through a real jsonb column", () => {
  it("returns every supported value unchanged after PostgreSQL stores it", async () => {
    await fc.assert(
      fc.asyncProperty(storableValue, async (value) => {
        const { rows } = await db.pool.query<{ v: unknown }>("select $1::jsonb as v", [encodeText(value)]);
        assertSameValue(decode(rows[0]?.v), value);
      }),
      { numRuns: 300 },
    );
  });

  it("runs on PostgreSQL 18 or newer, which the schema's uuidv7() needs", async () => {
    const { rows } = await db.pool.query<{ v: string }>("select current_setting('server_version_num') as v");
    expect(Number(rows[0]?.v)).toBeGreaterThanOrEqual(180000);
  });
});
