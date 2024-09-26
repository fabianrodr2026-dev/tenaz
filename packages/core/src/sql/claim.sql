-- Claim runs (3.5). $1 queue, $2 limit, $3 worker id, $4 lease in milliseconds,
-- $5/$6 the workflow names and versions this worker has registered (parallel arrays).
-- skip locked lets many workers claim at once; each claim raises the fencing token and is logged.

with picked as (
  select id from tenaz.runs
  where queue = $1
    and status in ('pending','sleeping','waiting')
    and available_at <= now()
    and (workflow_name, workflow_version) in (select * from unnest($5::text[], $6::text[]))
  order by priority desc, available_at, id
  limit $2
  for update skip locked
), claimed as (
  update tenaz.runs r
  set status = 'running', lease_owner = $3, lease_expires_at = now() + $4::float8 * interval '1 millisecond',
      fencing_token = r.fencing_token + 1, claims = r.claims + 1,
      started_at = coalesce(r.started_at, now())
  from picked where r.id = picked.id
  returning r.id, r.tenant_id, r.workflow_name, r.workflow_version, r.input, r.fencing_token,
            r.cancel_requested, r.claims, r.priority, r.available_at, r.trace_context
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, fencing_token, worker_id)
  select tenant_id, id, 'run_claimed', fencing_token, $3 from claimed
)
select id, workflow_name, workflow_version, input, fencing_token, cancel_requested, claims, trace_context
from claimed
order by priority desc, available_at, id;
