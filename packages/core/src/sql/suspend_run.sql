-- Give up the lease while the run waits (3.7, 3.8): sleeping until a time, or waiting for a signal or a child.
-- The token is left alone; the next claim raises it. available_at is the wake time in database time,
-- or null to wait with no timeout. A run asked to cancel is not suspended: the caller delivers the cancellation.
-- $1 run, $2 fencing token, $3 status ('sleeping' or 'waiting'), $4 wake time, $5 delay in ms from now
-- (used when $4 is null), $6 worker id, $7 reason

with suspended as (
  update tenaz.runs
  set status = $3, lease_owner = null, lease_expires_at = null,
      available_at = coalesce($4::timestamptz, now() + $5::float8 * interval '1 millisecond')
  where id = $1 and fencing_token = $2 and status = 'running' and not cancel_requested
  returning id, tenant_id, available_at
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, fencing_token, worker_id, data)
  select tenant_id, id, 'run_suspended', $2, $6,
         jsonb_build_object('status', $3::text, 'reason', $7::text, 'wake_at', available_at)
  from suspended
)
select id, available_at from suspended;
