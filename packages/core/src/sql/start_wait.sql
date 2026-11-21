-- Save a pending step for a sleep, a signal wait or a child (3.7), guarded by the fencing token.
-- The wake time is fixed here, in database time, so replay never extends it. Null means no timeout.
-- $1 run, $2 fencing token, $3 seq, $4 name, $5 kind ('sleep', 'wait', 'child'), $6 wake time,
-- $7 delay in ms from now (used when $6 is null), $8 worker id

with guard as (
  select id, tenant_id from tenaz.runs
  where id = $1 and fencing_token = $2 and status = 'running'
  for share
), saved as (
  insert into tenaz.steps (run_id, seq, name, kind, status, wake_at, fencing_token)
  select id, $3, $4, $5, 'pending', coalesce($6::timestamptz, now() + $7::float8 * interval '1 millisecond'), $2
  from guard
  on conflict (run_id, seq) do nothing
  returning run_id, seq, wake_at
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, seq, fencing_token, worker_id, data)
  select guard.tenant_id, saved.run_id, 'step_waiting', saved.seq, $2, $8,
         jsonb_build_object('name', $4::text, 'kind', $5::text, 'wake_at', saved.wake_at)
  from saved join guard on guard.id = saved.run_id
)
select seq, wake_at, (wake_at is not null and wake_at <= now()) as due, now() as db_now from saved;
