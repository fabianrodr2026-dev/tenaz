#!/usr/bin/env node
// The tenaz command line: pnpm tenaz <command> (see USAGE). Reads DATABASE_URL or --database-url.
import pg from "pg";
import { runCommand, USAGE } from "./commands.ts";

const argv = process.argv.slice(2);
const flag = argv.indexOf("--database-url");
const url = (flag >= 0 ? argv[flag + 1] : undefined) ?? process.env["DATABASE_URL"];
if (!url) {
  console.error("Set DATABASE_URL or pass --database-url.\n");
  console.error(USAGE.join("\n"));
  process.exit(2);
}

const pool = new pg.Pool({ connectionString: url, max: 2 });
pool.on("error", () => {});
try {
  const result = await runCommand(argv, { db: pool });
  const out = result.code === 0 ? process.stdout : process.stderr;
  out.write(`${result.lines.join("\n")}\n`);
  process.exitCode = result.code;
} finally {
  await pool.end();
}
