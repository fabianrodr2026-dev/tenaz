import { readFileSync } from "node:fs";

/** Every statement the engine runs. Each name is a file in ./sql/. */
export type SqlName =
  | "any_finished_child"
  | "any_unconsumed_signal"
  | "cancel_requested"
  | "checkpoint"
  | "claim"
  | "complete_wait"
  | "ensure_tenant"
  | "fail_wait"
  | "find_child"
  | "find_run_by_key"
  | "find_signal_by_dedup"
  | "finish_run"
  | "get_run"
  | "heartbeat"
  | "insert_signal"
  | "load_attempts"
  | "load_steps"
  | "lock_run"
  | "lock_run_guarded"
  | "mark_signal_consumed"
  | "next_signal"
  | "notify_queue"
  | "pending_wait_step"
  | "reaper"
  | "record_attempt"
  | "record_history"
  | "release_run"
  | "request_cancel"
  | "run_status"
  | "start_child"
  | "start_run"
  | "start_wait"
  | "suspend_run"
  | "tx_guard"
  | "wake_run"
  | "wake_waiting_run";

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
