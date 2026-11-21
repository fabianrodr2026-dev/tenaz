import EmbeddedPostgres from "embedded-postgres";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";

export interface TestServer {
  /** A connection string for a role that may create and drop databases. */
  readonly adminUrl: string;
  stop(): Promise<void>;
}

/**
 * Uses TENAZ_TEST_DATABASE_URL when it is set (CI runs PostgreSQL as a service).
 * Otherwise starts a throwaway PostgreSQL 18 from the embedded-postgres binaries.
 */
export async function startTestServer(): Promise<TestServer> {
  const external = process.env["TENAZ_TEST_DATABASE_URL"];
  if (external) {
    return { adminUrl: external, stop: () => Promise.resolve() };
  }

  const port = await freePort();
  const root = await mkdtemp(join(tmpdir(), "tenaz-pg-"));
  const server = new EmbeddedPostgres({
    databaseDir: join(root, "data"),
    port,
    user: "postgres",
    password: "postgres",
    authMethod: "scram-sha-256",
    persistent: false,
    initdbFlags: ["--encoding=UTF8", "--locale=C"],
    postgresFlags: ["-c", "max_connections=300", "-c", "fsync=off", "-c", "synchronous_commit=off"],
    onLog: () => {},
    onError: () => {},
  });

  await server.initialise();
  await server.start();

  return {
    adminUrl: `postgres://postgres:postgres@127.0.0.1:${port}/postgres`,
    async stop() {
      await server.stop();
      await rm(root, { recursive: true, force: true });
    },
  };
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
