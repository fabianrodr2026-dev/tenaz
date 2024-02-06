-- Reaper (3.5). Safe to run from any worker, more than once. $1 how many runs at most.
-- A run whose lease expired goes back to pending. The token is left alone: the next claim raises it,
-- which fences the old owner. After too many recoveries the run fails instead.

with expired as (
  select id from tenaz.runs
  where status = 'running' and lease_expires_at < now()
  order by lease_expires_at
  limit $1
  for update skip locked
), reaped as (
  update tenaz.runs r
  set status      = case when r.recoveries + 1 > r.max_recoveries then 'failed' else 'pending' end,
      error       = case when r.recoveries + 1 > r.max_recoveries
                         then '{"name":"TenazError","message":"The run lost its lease too many times","code":"max_recoveries_exceeded"}'::jsonb
                         else r.error end,
      finished_at = case when r.recoveries + 1 > r.max_recoveries then now() end,
      recoveries  = r.recoveries + 1,
      lease_owner = null, lease_expires_at = null, available_at = now()
  from expired where r.id = expired.id
  returning r.id, r.tenant_id, r.status, r.recoveries, r.fencing_token, r.parent_run_id
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, fencing_token, data)
  select tenant_id, id, case when status = 'failed' then 'run_failed' else 'run_recovered' end, fencing_token,
         jsonb_build_object('reason', 'lease_expired', 'recoveries', recoveries)
  from reaped
)
select id, status, recoveries, parent_run_id from reaped;
