-- Put a failed run back to pending for a retry from its last checkpoint (3.8). $1 run, $2 first seq run again

with reset as (
  update tenaz.runs
  set status = 'pending', error = null, output = null, finished_at = null, recoveries = 0, cancel_requested = false,
      available_at = now(), lease_owner = null, lease_expires_at = null
  where id = $1 and status = 'failed'
  returning id, tenant_id, queue
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, data)
  select tenant_id, id, 'run_retried', jsonb_build_object('from_seq', $2::int) from reset
)
select id, pg_notify('tenaz_runs', queue)::text as notified from reset;
