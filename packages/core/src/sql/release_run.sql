-- Give a run back without counting a recovery, e.g. when a worker shuts down (3.6).
-- Another worker can claim it at once; the next claim raises the token and fences this one.
-- $1 run, $2 fencing token, $3 worker id

with released as (
  update tenaz.runs
  set status = 'pending', lease_owner = null, lease_expires_at = null, available_at = now()
  where id = $1 and fencing_token = $2 and status = 'running'
  returning id, tenant_id, queue
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, fencing_token, worker_id)
  select tenant_id, id, 'run_released', $2, $3 from released
)
select id, pg_notify('tenaz_runs', queue)::text as notified from released;
