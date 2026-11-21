import { resolve } from "node:path";
import { parseArgs } from "node:util";
import pg from "pg";
import { migrate } from "./index.ts";

const { values } = parseArgs({
  options: {
    dir: { type: "string" },
    url: { type: "string" },
  },
});

const url = values.url ?? process.env["DATABASE_URL"];
if (!url) {
  console.error("Set DATABASE_URL or pass --url.");
  process.exit(2);
}

const client = new pg.Client({ connectionString: url });
await client.connect();
try {
  const result = await migrate(client, values.dir ? { dir: resolve(values.dir) } : {});
  if (result.applied.length === 0) {
    console.log(`Already up to date at ${result.current ?? "nothing"}.`);
  } else {
    console.log(`Applied ${result.applied.join(", ")}. Now at ${result.current ?? "nothing"}.`);
  }
} catch (error) {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
} finally {
  await client.end();
}
