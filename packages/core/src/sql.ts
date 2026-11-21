import { readFileSync } from "node:fs";

/** Every statement the engine runs. Each name is a file in ./sql/. */
export type SqlName =
  | "checkpoint"
  | "claim"
  | "complete_wait"
  | "ensure_tenant"
  | "find_run_by_key"
  | "finish_run"
  | "get_run"
  | "heartbeat"
  | "load_attempts"
  | "load_steps"
  | "reaper"
  | "record_attempt"
  | "record_history"
  | "release_run"
  | "start_run"
  | "start_wait"
  | "suspend_run"
  | "tx_guard";

const cache = new Map<SqlName, string>();

/** Reads an engine statement once and keeps it. The SQL lives in files so it can be reviewed and run in psql. */
export function sql(name: SqlName): string {
  let text = cache.get(name);
  if (text === undefined) {
    text = readFileSync(new URL(`./sql/${name}.sql`, import.meta.url), "utf8");
    cache.set(name, text);
  }
  return text;
}
