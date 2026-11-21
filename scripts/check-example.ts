// node scripts/check-example.ts   (after pnpm build)
// The release gate (plan T4): install Tenaz from its packed packages into an empty app outside the workspace,
// run the example shop there, hard-kill its worker mid-way, start another, and check every order completed with
// each payment and email applied exactly once.
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { cpSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import type * as PgModule from "pg";
import { createDatabase, databaseUrl } from "../packages/testkit/src/databases.ts";
import { startTestServer } from "../packages/testkit/src/server.ts";

const root = resolve(import.meta.dirname, "..");
const execPath = process.env["npm_execpath"];
if (!execPath) throw new Error("Run this with pnpm: pnpm check:example");
const pnpm = /\.c?js$/.test(execPath) ? [process.execPath, execPath] : [execPath];
const run = (args: string[], cwd: string) => execFileSync(pnpm[0]!, [...pnpm.slice(1), ...args], { cwd, stdio: "pipe" });

const ORDERS = 6;
const work = mkdtempSync(join(tmpdir(), "tenaz-example-"));
const packs = join(work, "packs");
const app = join(work, "app");
const server = await startTestServer({ embedded: true, durable: true });
let worker: ChildProcess | undefined;

function log(message: string): void {
  console.log(`[check:example] ${message}`);
}

try {
  // 1. Pack the published packages and install them, and only them, into an empty app.
  mkdirSync(packs);
  for (const name of ["core", "migrations", "sdk", "cli"]) run(["pack", "--pack-destination", packs], join(root, "packages", name));
  const tarball = (name: string) => `file:${join(packs, readdirSync(packs).find((f) => f.startsWith(`tenaz-${name}-`))!).replace(/\\/g, "/")}`;
  mkdirSync(join(app, "src"), { recursive: true });
  for (const file of ["shop.ts", "main.ts", "schema.sql"]) cpSync(join(root, "examples/basic/src", file), join(app, "src", file));
  writeFileSync(
    join(app, "package.json"),
    JSON.stringify(
      {
        name: "tenaz-installed-example",
        private: true,
        type: "module",
        dependencies: { "@tenaz/sdk": tarball("sdk"), "@tenaz/migrations": tarball("migrations"), "@tenaz/cli": tarball("cli"), pg: "8.23.1" },
      },
      null,
      2,
    ),
  );
  // @tenaz/core is not on any registry: the other packages get it from its tarball too.
  writeFileSync(join(app, "pnpm-workspace.yaml"), `overrides:
  "@tenaz/core": "${tarball("core")}"
`);
  run(["install", "--no-frozen-lockfile"], app);
  log("installed @tenaz/sdk, @tenaz/migrations and @tenaz/cli from their tarballs");

  // 2. A fresh database, set up by the installed packages (their migrations ship as SQL).
  const dbName = await createDatabase(server.adminUrl, { name: "tenaz_example_gate" });
  const env = { ...process.env, DATABASE_URL: databaseUrl(server.adminUrl, dbName) };
  const shop = (...args: string[]) => execFileSync(process.execPath, ["src/main.ts", ...args], { cwd: app, env, encoding: "utf8" }).trim();
  const startWorker = () => spawn(process.execPath, ["src/main.ts", "worker"], { cwd: app, env, stdio: "ignore" });
  shop("setup");
  shop("stock", "mug", "20");

  // 3. Orders, and a worker killed (kill -9) the moment one of them is in flight.
  const runIds = Array.from({ length: ORDERS }, (_, i) => shop("order", `gate-${i}`, "mug", "1"));
  const pg = (await import(pathToFileURL(createRequire(join(app, "package.json")).resolve("pg")).href)) as typeof PgModule;
  const watcher = new pg.default.Client({ connectionString: env.DATABASE_URL });
  await watcher.connect();
  worker = startWorker();
  const killDeadline = Date.now() + 30_000;
  while ((await watcher.query("select 1 from tenaz.runs where status = 'running'")).rowCount === 0) {
    if (Date.now() > killDeadline) throw new Error("no run ever started");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  worker.kill("SIGKILL");
  await watcher.end();
  log(`placed ${ORDERS} orders and killed the worker while they ran`);
  await new Promise((resolve) => setTimeout(resolve, 300));
  worker = startWorker();

  // 4. The new worker recovers the runs (after the dead worker's 30 s leases expire), then the orders ship.
  const status = (id: string) => JSON.parse(shop("status", id)) as { status: string; output: { status?: string } | null; error: string | null };
  const waitFor = async (what: string, ok: () => boolean, timeoutMs: number) => {
    const deadline = Date.now() + timeoutMs;
    while (!ok()) {
      if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
  };
  await waitFor("every order to wait for its shipment", () => runIds.every((id) => status(id).status === "waiting"), 90_000);
  for (const [i, id] of runIds.entries()) shop("ship", id, `TRACK-${i}`);
  await waitFor("every order to succeed", () => runIds.every((id) => status(id).status === "succeeded"), 30_000);

  // 5. Each order charged and emailed once, and the stock adds up.
  const client = new pg.default.Client({ connectionString: env.DATABASE_URL });
  await client.connect();
  const count = async (sql: string) => Number((await client.query<{ n: string }>(sql)).rows[0]?.n);
  const payments = await count("select count(*) as n from shop.payments where not refunded");
  const emails = await count("select count(*) as n from shop.emails");
  const stock = await count("select available as n from shop.stock where sku = 'mug'");
  const recoveries = await count("select coalesce(sum(recoveries), 0) as n from tenaz.runs");
  await client.end();
  if (recoveries === 0) throw new Error("the crash recovered no run, so it proved nothing");
  if (payments !== ORDERS || emails !== ORDERS || stock !== 20 - ORDERS) {
    throw new Error(`expected ${ORDERS} payments, ${ORDERS} emails and ${20 - ORDERS} mugs; got ${payments}, ${emails}, ${stock}`);
  }

  // 6. The installed command line works too.
  const cli = join(app, "node_modules/@tenaz/cli/dist/main.js");
  const listed = JSON.parse(execFileSync(process.execPath, [cli, "list", "--status", "succeeded", "--json"], { env, encoding: "utf8" })) as unknown[];
  if (listed.length !== ORDERS) throw new Error(`the installed CLI listed ${listed.length} succeeded runs, expected ${ORDERS}`);

  log(`passed: ${ORDERS} orders shipped after a worker crash (${recoveries} runs recovered); one payment and one email each`);
} catch (error) {
  console.error(`[check:example] FAILED: ${(error as Error).message}`);
  process.exitCode = 1;
} finally {
  worker?.kill("SIGKILL");
  await server.stop();
  rmSync(work, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
}
