-- Finish a run (3.5): every move to a final state goes through here, guarded by the fencing token.
-- $1 run, $2 fencing token, $3 status ('succeeded', 'failed' or 'cancelled'), $4 output, $5 error, $6 worker id

with finished as (
  update tenaz.runs
  set status = $3, output = $4, error = $5, finished_at = now(), lease_owner = null, lease_expires_at = null
  where id = $1 and fencing_token = $2 and status = 'running'
  returning id, tenant_id, parent_run_id
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, fencing_token, worker_id)
  select tenant_id, id, 'run_' || $3::text, $2, $6 from finished
)
select id, parent_run_id from finished;
