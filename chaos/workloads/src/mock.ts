import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";

export interface Delivery {
  readonly key: string;
  readonly value: number;
  /** True when the key had already been applied: the receiver deduplicated it. */
  readonly duplicate: boolean;
  /** True when the mock answered 500 on purpose (see failFirst); nothing was applied. */
  readonly failed: boolean;
  readonly at: number;
}

/**
 * A stand-in for an external service that deduplicates on the idempotency key, the way design 3.2
 * guarantee 4 expects. It records every delivery so the checker can compare it with the checkpoints.
 */
export interface RecordingMock {
  readonly url: string;
  /** Every request, in arrival order, duplicates included. */
  readonly deliveries: readonly Delivery[];
  /** The value applied for each key: the first one that arrived. */
  readonly applied: ReadonlyMap<string, number>;
  close(): Promise<void>;
}

export interface RecordingMockOptions {
  /** Extra latency per request, so faults can land while a step is in flight. */
  readonly delayMs?: (key: string) => number;
  /** Answer 500 to the first N deliveries of a key, so callers have to retry. */
  readonly failFirst?: (key: string) => number;
}

export async function startRecordingMock(options: RecordingMockOptions = {}): Promise<RecordingMock> {
  const deliveries: Delivery[] = [];
  const applied = new Map<string, number>();
  const attempts = new Map<string, number>();

  const server = createServer((request, response) => {
    handle(request, response).catch(() => send(response, 500, { error: "internal" }));
  });

  async function handle(request: IncomingMessage, response: ServerResponse): Promise<void> {
    if (request.method !== "POST" || request.url !== "/apply") return send(response, 404, { error: "not found" });
    const body = await readJson(request);
    const key = (body as { key?: unknown } | null)?.key;
    const value = (body as { value?: unknown } | null)?.value;
    if (typeof key !== "string" || typeof value !== "number") return send(response, 400, { error: "key and value required" });

    const delay = options.delayMs?.(key) ?? 0;
    if (delay > 0) await new Promise((resolve) => setTimeout(resolve, delay));

    const attempt = (attempts.get(key) ?? 0) + 1;
    attempts.set(key, attempt);
    if (attempt <= (options.failFirst?.(key) ?? 0)) {
      deliveries.push({ key, value, duplicate: false, failed: true, at: Date.now() });
      return send(response, 500, { error: "failing on purpose" });
    }

    const existing = applied.get(key);
    deliveries.push({ key, value, duplicate: existing !== undefined, failed: false, at: Date.now() });
    if (existing === undefined) applied.set(key, value);
    send(response, 200, { value: existing ?? value, duplicate: existing !== undefined });
  }

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;

  return {
    url: `http://127.0.0.1:${port}`,
    deliveries,
    applied,
    close: () =>
      new Promise((resolve) => {
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}

export function mockClient(url: string) {
  return {
    async apply(key: string, value: number, signal?: AbortSignal): Promise<number> {
      const response = await fetch(`${url}/apply`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ key, value }),
        ...(signal ? { signal } : {}),
      });
      if (!response.ok) throw new Error(`The mock answered ${response.status}`);
      const body = (await response.json()) as { value: number };
      return body.value;
    },
  };
}

async function readJson(request: IncomingMessage): Promise<unknown> {
  const chunks: Buffer[] = [];
  for await (const chunk of request) chunks.push(chunk as Buffer);
  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8"));
  } catch {
    return null;
  }
}

function send(response: ServerResponse, status: number, body: unknown): void {
  response.writeHead(status, { "content-type": "application/json" });
  response.end(JSON.stringify(body));
}
