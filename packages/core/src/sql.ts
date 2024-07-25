import { readFileSync } from "node:fs";

/** Every statement the engine runs. Each name is a file in ./sql/. */
export type SqlName =
  | "advance_schedule"
  | "any_finished_child"
  | "any_unconsumed_signal"
  | "cancel_requested"
  | "checkpoint"
  | "claim"
  | "clear_steps_from"
  | "complete_wait"
  | "delete_schedule"
  | "due_schedules"
  | "ensure_tenant"
  | "fail_wait"
  | "find_child"
  | "find_run_by_key"
  | "find_signal_by_dedup"
  | "find_tenant"
  | "finish_run"
  | "get_run"
  | "get_schedule"
  | "get_schedule_by_id"
  | "heartbeat"
  | "insert_signal"
  | "last_failed_step"
  | "list_all_schedules"
  | "list_runs"
  | "list_schedules"
  | "load_attempts"
  | "load_steps"
  | "lock_run"
  | "lock_run_guarded"
  | "mark_signal_consumed"
  | "next_signal"
  | "notify_queue"
  | "oldest_pending"
  | "oldest_transaction"
  | "pending_wait_step"
  | "queue_depth"
  | "reaper"
  | "record_attempt"
  | "record_history"
  | "release_run"
  | "request_cancel"
  | "reset_failed_run"
  | "run_history"
  | "run_parent"
  | "run_status"
  | "set_schedule_paused"
  | "start_child"
  | "start_run"
  | "start_wait"
  | "suspend_run"
  | "table_stats"
  | "tx_guard"
  | "upsert_schedule"
  | "wake_run"
  | "wake_stranded"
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
