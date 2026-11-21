import { defineWorkflow, silentLogger, Tenaz } from "@tenaz/sdk";
import { useTestDatabase } from "@tenaz/testkit";
import { randomUUID } from "node:crypto";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createConsole } from "../../src/index.ts";

const db = useTestDatabase({ poolSize: 12 });

let tenaz: Tenaz;
let server: Server;
let base: string;
let denied = false;
let broken = true;
const queue = `q-${randomUUID()}`;
const ids: Record<string, string> = {};

const echo = defineWorkflow({ name: "console.echo", version: "1" }, async (ctx, input: unknown) => ctx.step("echo", () => input));
const flaky = defineWorkflow({ name: "console.flaky", version: "1" }, async (ctx) =>
  ctx.step("call", () => {
    if (broken) throw new Error("upstream <down>");
    return "ok";
  }),
);
const waiter = defineWorkflow({ name: "console.waiter", version: "1" }, async (ctx) => ctx.waitForEvent("never"));

beforeAll(async () => {
  tenaz = new Tenaz({ pool: db.pool, tenant: "console-tests", logger: silentLogger });
  void tenaz.worker({ queue, workflows: [echo, flaky, waiter], pollMs: 50 }).run();
  const runs = {
    echo: await tenaz.start(echo, { note: "<script>alert(1)</script>" }, { queue }),
    flaky: await tenaz.start(flaky, null, { queue }),
    waiter: await tenaz.start(waiter, null, { queue }),
  };
  await runs.echo.result({ timeoutMs: 10_000 });
  await runs.flaky.result({ timeoutMs: 10_000 }).catch(() => undefined);
  for (const [name, handle] of Object.entries(runs)) ids[name] = handle.id;
  await tenaz.schedule("hourly-report", echo, "report", { cron: "0 * * * *", queue });

  const handler = createConsole({ db: db.pool, basePath: "/admin/tenaz", authorize: () => !denied });
  server = createServer((req, res) => {
    void handler(req, res);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  base = `http://127.0.0.1:${(server.address() as AddressInfo).port}/admin/tenaz`;
});

afterAll(async () => {
  server.closeAllConnections();
  await new Promise((resolve) => server.close(resolve));
  await tenaz.close();
});

const get = async (path: string) => {
  const response = await fetch(`${base}${path}`, { redirect: "manual" });
  return { status: response.status, type: response.headers.get("content-type") ?? "", text: await response.text(), location: response.headers.get("location") };
};
const post = (path: string, origin = new URL(base).origin) =>
  fetch(`${base}${path}`, { method: "POST", redirect: "manual", headers: { origin, "content-type": "application/x-www-form-urlencoded" }, body: "" });

describe("console", () => {
  it("lists runs with filters, and links to each run", async () => {
    const page = await get("/runs");
    expect(page.status).toBe(200);
    expect(page.type).toContain("text/html");
    expect(page.text).toContain(`href="/admin/tenaz/runs/${ids["echo"]}"`);
    expect(page.text).toContain("console.flaky@1");

    const failed = await get("/runs?status=failed");
    expect(failed.text).toContain(ids["flaky"]);
    expect(failed.text).not.toContain(ids["echo"]);
  });

  it("redirects the base path to the runs", async () => {
    const page = await get("/");
    expect(page.status).toBe(302);
    expect(page.location).toBe("/admin/tenaz/runs");
  });

  it("shows a run's steps and history, escaping what the run carries", async () => {
    const page = await get(`/runs/${ids["echo"]!}`);
    expect(page.status).toBe(200);
    expect(page.text).toContain("&lt;script&gt;alert(1)&lt;/script&gt;");
    expect(page.text).not.toContain("<script>alert(1)</script>");
    expect(page.text).toContain("run_claimed");
    expect(page.text).toMatch(/echo<\/td>\s*<td>completed/);

    const failed = await get(`/runs/${ids["flaky"]!}`);
    expect(failed.text).toContain("upstream &lt;down&gt;");
    expect(failed.text).toContain(`action="/admin/tenaz/runs/${ids["flaky"]}/retry"`);
  });

  it("retries a failed run and cancels a running one", async () => {
    broken = false;
    const retried = await post(`/runs/${ids["flaky"]!}/retry`);
    expect(retried.status).toBe(303);
    expect(retried.headers.get("location")).toBe(`/admin/tenaz/runs/${ids["flaky"]}`);
    expect(await tenaz.result(ids["flaky"]!, { timeoutMs: 10_000 })).toBe("ok");

    const cancelled = await post(`/runs/${ids["waiter"]!}/cancel`);
    expect(cancelled.status).toBe(303);
    await expect(tenaz.result(ids["waiter"]!, { timeoutMs: 10_000 })).rejects.toMatchObject({ status: "cancelled" });
  });

  it("refuses actions posted from another site", async () => {
    const forged = await post(`/runs/${ids["echo"]!}/cancel`, "https://evil.example");
    expect(forged.status).toBe(403);
  });

  it("lists schedules and pauses one", async () => {
    const page = await get("/schedules");
    expect(page.text).toContain("hourly-report");
    expect(page.text).toContain("console-tests");
    const schedule = await tenaz.getSchedule("hourly-report");
    const paused = await post(`/schedules/${schedule!.id}/pause`);
    expect(paused.status).toBe(303);
    expect((await tenaz.getSchedule("hourly-report"))?.paused).toBe(true);
    await post(`/schedules/${schedule!.id}/resume`);
    expect((await tenaz.getSchedule("hourly-report"))?.paused).toBe(false);
  });

  it("shows queue health and serves metrics", async () => {
    const health = await get("/health");
    expect(health.text).toContain("Oldest open transaction");
    expect(health.text).toContain("runs");
    const metrics = await get("/metrics");
    expect(metrics.type).toContain("text/plain");
    expect(metrics.text).toContain("# TYPE tenaz_queue_depth gauge");
  });

  it("answers 404 for unknown pages and runs, and 403 when not authorized", async () => {
    expect((await get("/nowhere")).status).toBe(404);
    expect((await get(`/runs/${randomUUID()}`)).status).toBe(404);
    denied = true;
    try {
      expect((await get("/runs")).status).toBe(403);
    } finally {
      denied = false;
    }
  });
});
