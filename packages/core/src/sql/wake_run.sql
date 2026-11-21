-- Wake a waiting run, e.g. the parent of a child that just finished (3.7). The update waits for any row lock a
-- deciding worker holds and then re-checks the status, so a run that is about to wait is not left waiting.
-- $1 run, $2 what woke it (for the history)

with woke as (
  update tenaz.runs set status = 'pending', available_at = now()
  where id = $1 and status = 'waiting'
  returning id, tenant_id, queue
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, data)
  select tenant_id, id, 'run_woken', jsonb_build_object('by', $2::text) from woke
)
select id, pg_notify('tenaz_runs', queue)::text as notified from woke;
