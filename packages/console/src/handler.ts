import {
  FINAL_STATUSES,
  decode,
  getHistory,
  getRun,
  getScheduleById,
  listAllSchedules,
  listRuns,
  loadSteps,
  queueHealth,
  renderHealth,
  requestCancel,
  retryRun,
  setSchedulePaused,
  type Connectable,
  type Queryable,
  type RunStatus,
} from "@tenaz/core";
import type { IncomingMessage, ServerResponse } from "node:http";
import { actionButton, link, page, previewHtml, raw, table, text, type Html } from "./html.ts";

export interface ConsoleOptions {
  /** A pg pool on the application's database. */
  readonly db: Queryable & Connectable;
  /** Where the console is mounted, e.g. "/admin/tenaz". Defaults to the root. */
  readonly basePath?: string;
  /** Your access check, e.g. "is this an admin session". The console itself has no login. */
  readonly authorize?: (request: IncomingMessage) => boolean | Promise<boolean>;
  /** What /metrics serves. Defaults to the queue-health gauges; pass tenaz.metrics for worker metrics too. */
  readonly metrics?: () => Promise<string>;
}

const STATUSES: readonly RunStatus[] = ["pending", "running", "sleeping", "waiting", "succeeded", "failed", "cancelled"];

/**
 * The operator console (design 6.1) as a plain Node request handler: runs, run detail with retry and cancel,
 * schedules, queue health and metrics. Mount it behind your own admin access check.
 */
export function createConsole(options: ConsoleOptions): (request: IncomingMessage, response: ServerResponse) => Promise<void> {
  const base = (options.basePath ?? "").replace(/\/+$/, "");
  const db = options.db;

  return async (request, response) => {
    try {
      const url = new URL(request.url ?? "/", "http://console.local");
      if (base && url.pathname !== base && !url.pathname.startsWith(`${base}/`)) return send(response, 404, "Not found");
      const path = url.pathname.slice(base.length) || "/";

      if (options.authorize && !(await options.authorize(request))) return send(response, 403, "Forbidden");

      if (request.method === "POST") {
        if (!sameOrigin(request)) return send(response, 403, "This action must come from the console's own pages");
        return await act(path, response);
      }
      if (request.method !== "GET" && request.method !== "HEAD") return send(response, 405, "Method not allowed");
      return await show(path, url.searchParams, response);
    } catch (error) {
      return send(response, 500, `Console error: ${(error as Error).message}`);
    }
  };

  async function show(path: string, query: URLSearchParams, response: ServerResponse): Promise<void> {
    if (path === "/") return redirect(response, 302, `${base}/runs`);
    if (path === "/runs") return html(response, await runsPage(query));
    const runMatch = /^\/runs\/([0-9a-f-]{36})$/.exec(path);
    if (runMatch) {
      const body = await runPage(runMatch[1]!);
      return body ? html(response, body) : send(response, 404, "Run not found");
    }
    if (path === "/schedules") return html(response, await schedulesPage());
    if (path === "/health") return html(response, await healthPage());
    if (path === "/metrics") {
      const body = options.metrics ? await options.metrics() : renderHealth(await queueHealth(db));
      response.writeHead(200, { "content-type": "text/plain; version=0.0.4; charset=utf-8" });
      response.end(body);
      return;
    }
    return send(response, 404, "Not found");
  }

  async function act(path: string, response: ServerResponse): Promise<void> {
    const run = /^\/runs\/([0-9a-f-]{36})\/(retry|cancel)$/.exec(path);
    if (run) {
      const [, runId, action] = run as unknown as [string, string, "retry" | "cancel"];
      const done = action === "retry" ? await retryRun(db, { runId }) : await requestCancel(db, { runId, reason: "console" });
      if (!done) return send(response, 404, "Run not found");
      return redirect(response, 303, `${base}/runs/${runId}`);
    }
    const schedule = /^\/schedules\/([0-9a-f-]{36})\/(pause|resume)$/.exec(path);
    if (schedule) {
      const [, id, action] = schedule as unknown as [string, string, "pause" | "resume"];
      const found = await getScheduleById(db, id);
      if (!found) return send(response, 404, "Schedule not found");
      await setSchedulePaused(db, { tenantId: found.tenantId, namespace: found.namespace, name: found.name, paused: action === "pause" });
      return redirect(response, 303, `${base}/schedules`);
    }
    return send(response, 404, "Not found");
  }

  async function runsPage(query: URLSearchParams): Promise<string> {
    const status = query.get("status");
    const workflow = query.get("workflow") || null;
    const queue = query.get("queue") || null;
    const runs = await listRuns(db, {
      status: status && (STATUSES as readonly string[]).includes(status) ? (status as RunStatus) : null,
      workflowName: workflow,
      queue,
      limit: 200,
    });
    const options = ["", ...STATUSES].map((s) => `<option value="${s}"${s === status ? " selected" : ""}>${s || "any status"}</option>`).join("");
    const filters = raw(
      `<form class="filters" method="get" action="${text(`${base}/runs`).html}">` +
        `<select name="status">${options}</select>` +
        `<input name="workflow" placeholder="workflow" value="${text(workflow ?? "").html}">` +
        `<input name="queue" placeholder="queue" value="${text(queue ?? "").html}">` +
        `<button type="submit">Filter</button></form>`,
    );
    return page(base, "Runs", [
      filters,
      table(
        ["Run", "Workflow", "Status", "Queue", "Created", "Finished"],
        runs.map((r) => [
          link(`${base}/runs/${r.id}`, r.id),
          text(`${r.workflowName}@${r.workflowVersion}`),
          text(r.status),
          text(r.queue),
          text(r.createdAt.toISOString()),
          text(r.finishedAt?.toISOString() ?? "-"),
        ]),
      ),
    ]);
  }

  async function runPage(runId: string): Promise<string | null> {
    const run = await getRun(db, runId);
    if (!run) return null;
    const [steps, history] = await Promise.all([loadSteps(db, runId), getHistory(db, runId)]);
    const actions: Html[] = [];
    if (run.status === "failed") actions.push(actionButton(`${base}/runs/${run.id}/retry`, "Retry from the last checkpoint"));
    if (!FINAL_STATUSES.has(run.status)) actions.push(actionButton(`${base}/runs/${run.id}/cancel`, "Cancel"));

    const fields: [string, Html][] = [
      ["Workflow", text(`${run.workflowName}@${run.workflowVersion}`)],
      ["Status", text(`${run.status}${run.cancelRequested && !FINAL_STATUSES.has(run.status) ? " (cancel requested)" : ""}`)],
      ["Queue", text(`${run.queue} (namespace ${run.namespace}, priority ${run.priority})`)],
      ["Parent", run.parentRunId ? link(`${base}/runs/${run.parentRunId}`, run.parentRunId) : text("-")],
      ["Created / started / finished", text(`${run.createdAt.toISOString()} / ${run.startedAt?.toISOString() ?? "-"} / ${run.finishedAt?.toISOString() ?? "-"}`)],
      ["Claims / recoveries", text(`${run.claims} / ${run.recoveries}`)],
      ["Input", previewHtml(run.input, 400)],
      ["Output", run.status === "succeeded" ? previewHtml(run.output, 400) : text("-")],
      ["Error", text(run.error ? `${run.error.name}: ${run.error.message}` : "-")],
    ];
    return page(base, `Run ${run.id}`, [
      raw(`<p>${actions.map((a) => a.html).join(" ")}</p>`),
      table(["Field", "Value"], fields.map(([label, value]) => [text(label), value])),
      raw("<h2>Steps</h2>"),
      table(
        ["Seq", "Kind", "Name", "Status", "Result"],
        steps.map((s) => [
          text(String(s.seq)),
          text(s.kind),
          text(s.name),
          text(s.status),
          s.status === "completed"
            ? previewHtml(decode(s.encodedOutput))
            : s.status === "failed"
              ? text(s.error?.message ?? "-")
              : text(`waiting until ${s.wakeAt?.toISOString() ?? "a signal or child"}`),
        ]),
      ),
      raw("<h2>History</h2>"),
      table(
        ["Id", "Event", "Seq", "Token", "At", "Data"],
        history.map((e) => [
          text(e.id),
          text(e.type),
          text(e.seq === null ? "-" : String(e.seq)),
          text(e.fencingToken === null ? "-" : String(e.fencingToken)),
          text(e.at.toISOString()),
          e.data ? previewHtml(e.data) : text("-"),
        ]),
      ),
    ]);
  }

  async function schedulesPage(): Promise<string> {
    const schedules = await listAllSchedules(db);
    return page(base, "Schedules", [
      table(
        ["Tenant", "Namespace", "Name", "Cron", "Time zone", "Workflow", "Queue", "Next", "Paused", ""],
        schedules.map((s) => [
          text(s.tenantName),
          text(s.namespace),
          text(s.name),
          text(s.cron),
          text(s.timezone),
          text(`${s.workflowName}@${s.workflowVersion}`),
          text(s.queue),
          text(s.nextFireAt.toISOString()),
          text(s.paused ? "yes" : "no"),
          actionButton(`${base}/schedules/${s.id}/${s.paused ? "resume" : "pause"}`, s.paused ? "Resume" : "Pause"),
        ]),
      ),
    ]);
  }

  async function healthPage(): Promise<string> {
    const health = await queueHealth(db);
    return page(base, "Queue health", [
      raw("<h2>Unfinished runs</h2>"),
      table(["Queue", "Status", "Runs"], health.depth.map((d) => [text(d.queue), text(d.status), text(String(d.count))])),
      raw("<h2>Oldest claimable run per queue</h2>"),
      table(["Queue", "Waiting (s)"], health.oldestPending.map((q) => [text(q.queue), text(q.seconds.toFixed(1))])),
      raw("<h2>Tables</h2>"),
      table(
        ["Table", "Live rows", "Dead rows", "Last autovacuum"],
        health.tables.map((t) => [text(t.table), text(String(t.live)), text(String(t.dead)), text(t.lastAutovacuum?.toISOString() ?? "never")]),
      ),
      raw(`<p>Oldest open transaction: ${text(health.oldestTransactionSeconds.toFixed(1)).html} s. Long ones stop dead rows being cleaned up.</p>`),
    ]);
  }
}

/** A POST must come from a page with the same host: a cross-site form cannot trigger retries or cancels. */
function sameOrigin(request: IncomingMessage): boolean {
  const host = request.headers.host;
  const source = request.headers.origin ?? request.headers.referer;
  if (!host || typeof source !== "string") return false;
  try {
    return new URL(source).host === host;
  } catch {
    return false;
  }
}

function html(response: ServerResponse, body: string): void {
  response.writeHead(200, { "content-type": "text/html; charset=utf-8", "x-content-type-options": "nosniff", "x-frame-options": "DENY" });
  response.end(body);
}

function redirect(response: ServerResponse, status: 302 | 303, location: string): void {
  response.writeHead(status, { location });
  response.end();
}

function send(response: ServerResponse, status: number, message: string): void {
  response.writeHead(status, { "content-type": "text/plain; charset=utf-8" });
  response.end(message);
}
