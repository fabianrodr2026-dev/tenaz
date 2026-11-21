import EmbeddedPostgres from "embedded-postgres";
import { spawn, spawnSync } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

export interface TestServer {
  /** A connection string for a role that may create and drop databases. */
  readonly adminUrl: string;
  /**
   * Crashes the server (pg_ctl stop -m immediate) and starts it again on the same data. Committed data
   * survives only on a durable server. Only for a server this process started.
   */
  readonly restart?: () => Promise<void>;
  stop(): Promise<void>;
}

export interface StartTestServerOptions {
  /** Start a server of our own even when TENAZ_TEST_DATABASE_URL is set (e.g. to restart it in chaos runs). */
  readonly embedded?: boolean;
  /** Keep fsync and synchronous commit on, so a crash loses no committed transaction. Slower. */
  readonly durable?: boolean;
}

/**
 * Uses TENAZ_TEST_DATABASE_URL when it is set (CI runs PostgreSQL as a service).
 * Otherwise starts a throwaway PostgreSQL 18 from the embedded-postgres binaries: embedded-postgres runs
 * initdb, and pg_ctl starts and stops the server, so shutdowns are orderly on every platform.
 */
export async function startTestServer(options: StartTestServerOptions = {}): Promise<TestServer> {
  const external = process.env["TENAZ_TEST_DATABASE_URL"];
  if (external && !options.embedded) {
    return { adminUrl: external, stop: () => Promise.resolve() };
  }

  const port = await freePort();
  const root = await mkdtemp(join(tmpdir(), "tenaz-pg-"));
  const dataDir = join(root, "data");
  await new EmbeddedPostgres({
    databaseDir: dataDir,
    port,
    user: "postgres",
    password: "postgres",
    authMethod: "scram-sha-256",
    persistent: true,
    initdbFlags: ["--encoding=UTF8", "--locale=C"],
    onLog: () => {},
    onError: () => {},
  }).initialise();

  const pgCtl = await pgCtlPath();
  const settings = ["-p", String(port), "-c", "max_connections=300"];
  if (!options.durable) settings.push("-c", "fsync=off", "-c", "synchronous_commit=off");
  const start = () =>
    run(pgCtl, ["start", "-D", dataDir, "-w", "-t", "60", "-l", join(root, "server.log"), "-o", settings.join(" ")]);
  const stop = (mode: "fast" | "immediate") => run(pgCtl, ["stop", "-D", dataDir, "-m", mode, "-w", "-t", "60"]);

  await start();
  let running = true;
  // If this process ends without calling stop(), do not leave the server behind.
  const onExit = () => {
    if (running) spawnSync(pgCtl, ["stop", "-D", dataDir, "-m", "immediate", "-w"], { stdio: "ignore" });
  };
  process.on("exit", onExit);

  return {
    adminUrl: `postgres://postgres:postgres@127.0.0.1:${port}/postgres`,
    async restart() {
      await stop("immediate");
      await start();
    },
    async stop() {
      if (running) {
        running = false;
        await stop("fast");
      }
      process.off("exit", onExit);
      await rm(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
    },
  };
}

async function pgCtlPath(): Promise<string> {
  // embedded-postgres only exports its main file; its binary helper sits next to it.
  const main = createRequire(import.meta.url).resolve("embedded-postgres");
  const helper = pathToFileURL(join(main, "..", "binary.js")).href;
  const { default: getBinaries } = (await import(helper)) as { default: () => Promise<{ pg_ctl: string }> };
  return (await getBinaries()).pg_ctl;
}

function run(command: string, args: readonly string[]): Promise<void> {
  return new Promise((resolve, reject) => {
    const child = spawn(command, args, { stdio: ["ignore", "pipe", "pipe"] });
    let output = "";
    child.stdout.on("data", (chunk: Buffer) => (output += chunk.toString("utf8")));
    child.stderr.on("data", (chunk: Buffer) => (output += chunk.toString("utf8")));
    child.on("error", reject);
    // "exit", not "close": the server pg_ctl starts inherits its pipes, so they stay open while it runs.
    child.on("exit", (code) => {
      if (code === 0) resolve();
      else reject(new Error(`pg_ctl ${args[0] ?? ""} exited with ${String(code)}: ${output.trim()}`));
    });
  });
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const probe = createServer();
    probe.unref();
    probe.on("error", reject);
    probe.listen(0, "127.0.0.1", () => {
      const address = probe.address();
      if (address === null || typeof address === "string") {
        probe.close();
        reject(new Error("Could not read the probe port"));
        return;
      }
      probe.close(() => resolve(address.port));
    });
  });
}
