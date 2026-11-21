/** Escapes text for HTML content and attribute values. Every value from the database goes through this. */
export function escapeHtml(value: string): string {
  return value.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");
}

/** HTML that is already safe: built only from escaped values and fixed markup. */
export interface Html {
  readonly html: string;
}

export const raw = (html: string): Html => ({ html });
export const text = (value: string): Html => raw(escapeHtml(value));

/** A short, one-line JSON view of a value, escaped. */
export function previewHtml(value: unknown, max = 80): Html {
  if (value === undefined) return text("-");
  let shown = typeof value === "bigint" ? value.toString() : (JSON.stringify(value, (_k, v: unknown) => (typeof v === "bigint" ? v.toString() : v)) ?? "-");
  shown = shown.replace(/\s+/g, " ");
  return text(shown.length > max ? `${shown.slice(0, max - 1)}…` : shown);
}

export function table(headers: readonly string[], rows: readonly (readonly Html[])[]): Html {
  if (rows.length === 0) return raw(`<p class="empty">Nothing here.</p>`);
  const head = headers.map((h) => `<th>${escapeHtml(h)}</th>`).join("");
  const body = rows.map((row) => `<tr>${row.map((cell) => `<td>${cell.html}</td>`).join("")}</tr>`).join("\n");
  return raw(`<table><thead><tr>${head}</tr></thead><tbody>\n${body}\n</tbody></table>`);
}

export function link(href: string, label: string): Html {
  return raw(`<a href="${escapeHtml(href)}">${escapeHtml(label)}</a>`);
}

/** A button that POSTs to `action`. */
export function actionButton(action: string, label: string): Html {
  return raw(`<form method="post" action="${escapeHtml(action)}"><button type="submit">${escapeHtml(label)}</button></form>`);
}

export function page(base: string, title: string, body: readonly Html[]): string {
  const nav = [
    link(`${base}/runs`, "Runs"),
    link(`${base}/schedules`, "Schedules"),
    link(`${base}/health`, "Queue health"),
    link(`${base}/metrics`, "Metrics"),
  ]
    .map((l) => l.html)
    .join(" · ");
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>${escapeHtml(title)} · Tenaz</title>
<style>
  body { font: 14px/1.4 system-ui, sans-serif; margin: 1.5rem; color: #1d1d1f; background: #fff; }
  nav { margin-bottom: 1rem; } h1 { font-size: 1.3rem; } h2 { font-size: 1.05rem; margin-top: 1.5rem; }
  table { border-collapse: collapse; width: 100%; } th, td { text-align: left; padding: .3rem .5rem; border-bottom: 1px solid #ddd; vertical-align: top; }
  th { background: #f4f4f6; } td { font-family: ui-monospace, monospace; font-size: 12px; word-break: break-all; }
  form { display: inline; } .empty { color: #666; } .filters input, .filters select { margin-right: .5rem; }
  @media (prefers-color-scheme: dark) { body { color: #eee; background: #161618; } th { background: #26262a; } td, th { border-color: #333; } a { color: #8ab4ff; } }
</style>
</head>
<body>
<nav>${nav}</nav>
<h1>${escapeHtml(title)}</h1>
${body.map((b) => b.html).join("\n")}
</body>
</html>`;
}
