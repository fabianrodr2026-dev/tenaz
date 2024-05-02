/** Columns padded to line up, two spaces apart. "(none)" when there are no rows. */
export function formatTable(headers: readonly string[], rows: readonly (readonly string[])[]): string[] {
  if (rows.length === 0) return ["(none)"];
  const widths = headers.map((header, i) => Math.max(header.length, ...rows.map((row) => (row[i] ?? "").length)));
  const line = (cells: readonly string[]) =>
    cells
      .map((cell, i) => (i === cells.length - 1 ? cell : cell.padEnd(widths[i] ?? 0)))
      .join("  ")
      .trimEnd();
  return [line(headers), ...rows.map(line)];
}

/** A value as short, one-line JSON for a table cell. */
export function preview(value: unknown, max = 60): string {
  if (value === undefined) return "-";
  const text = (typeof value === "bigint" ? value.toString() : (JSON.stringify(value, jsonReplacer) ?? "-")).replace(/\s+/g, " ");
  return text.length > max ? `${text.slice(0, max - 1)}…` : text;
}

/** JSON for --json output: bigints as strings, dates as ISO text. */
export function toJson(value: unknown): string {
  return JSON.stringify(value, jsonReplacer, 2);
}

function jsonReplacer(_key: string, value: unknown): unknown {
  return typeof value === "bigint" ? value.toString() : value;
}

export function isoOrDash(date: Date | null | undefined): string {
  return date ? date.toISOString() : "-";
}
