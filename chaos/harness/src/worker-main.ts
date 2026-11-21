// One chaos worker process. The harness forks it and talks to it over IPC.
import { createWorkloads } from "@tenaz/chaos-workloads";
import { consoleLogger, Tenaz } from "@tenaz/sdk";

const env = (name: string): string => {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is required`);
  return value;
};

const tenaz = new Tenaz({ connectionString: env("DATABASE_URL"), tenant: "chaos", poolSize: 12, logger: consoleLogger("warn") });
const { workflows } = createWorkloads({ mockUrl: env("MOCK_URL") });
const worker = tenaz.worker({
  queue: env("QUEUE"),
  workflows,
  concurrency: 8,
  leaseMs: Number(env("LEASE_MS")),
  heartbeatMs: Number(env("HEARTBEAT_MS")),
  pollMs: 200,
  reaperMs: 250,
  shutdownGraceMs: 2_000,
});

let stopping = false;
async function shutdown(): Promise<void> {
  if (stopping) return;
  stopping = true;
  await tenaz.close();
  process.exit(0);
}

process.on("message", (message: { type?: string; ms?: number }) => {
  if (message.type === "freeze" && typeof message.ms === "number") {
    // Blocks the whole event loop, like SIGSTOP: no timers, no heartbeats, no I/O until it ends.
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, message.ms);
  } else if (message.type === "stop") {
    void shutdown();
  }
});
process.on("SIGTERM", () => void shutdown());
process.on("disconnect", () => void shutdown());

await worker.run();
