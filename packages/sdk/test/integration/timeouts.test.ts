import { useTestDatabase } from "@tenaz/testkit";
import pg from "pg";
import { describe, expect, it } from "vitest";
import { engineTimeoutConfig, silentLogger, Tenaz } from "../../src/index.ts";

const db = useTestDatabase();

async function setting(client: Tenaz, name: string): Promise<string> {
  const { rows } = await client.pool.query<Record<string, string>>(`show ${name}`);
  return Object.values(rows[0]!)[0]!;
}

describe("engine timeouts", () => {
  it("protect the database by default on a pool Tenaz creates", async () => {
    const tenaz = new Tenaz({ connectionString: db.url, logger: silentLogger });
    try {
      expect(await setting(tenaz, "statement_timeout")).toBe("1min");
      expect(await setting(tenaz, "idle_in_transaction_session_timeout")).toBe("30s");
      expect(await setting(tenaz, "transaction_timeout")).toBe("2min");
    } finally {
      await tenaz.close();
    }
  });

  it("stop a statement that runs too long", async () => {
    const tenaz = new Tenaz({ connectionString: db.url, logger: silentLogger, timeouts: { statementMs: 200 } });
    try {
      await expect(tenaz.pool.query("select pg_sleep(2)")).rejects.toThrow(/statement timeout/);
    } finally {
      await tenaz.close();
    }
  });

  it("end a transaction left idle, so it cannot block cleanup", async () => {
    const tenaz = new Tenaz({ connectionString: db.url, logger: silentLogger, timeouts: { idleInTransactionMs: 150 } });
    const client = await tenaz.pool.connect();
    client.on("error", () => {});
    try {
      await client.query("begin");
      await new Promise((resolve) => setTimeout(resolve, 600));
      await expect(client.query("select 1")).rejects.toThrow();
    } finally {
      client.release(true);
      await tenaz.close();
    }
  });

  it("can be turned off", async () => {
    const tenaz = new Tenaz({ connectionString: db.url, logger: silentLogger, timeouts: false });
    try {
      expect(await setting(tenaz, "statement_timeout")).toBe("0");
    } finally {
      await tenaz.close();
    }
  });

  it("are available for a pool the application creates", async () => {
    const pool = new pg.Pool({ connectionString: db.url, max: 1, ...engineTimeoutConfig({ statementMs: 1_500 }) });
    try {
      const { rows } = await pool.query<{ statement_timeout: string }>("show statement_timeout");
      expect(rows[0]?.statement_timeout).toBe("1500ms");
    } finally {
      await pool.end();
    }
  });
});
