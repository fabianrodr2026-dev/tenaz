-- Complete a pending sleep, signal wait or child step (3.7), guarded by the fencing token.
-- With $5 true (sleeps), only once the wake time has passed by database time: timers never fire early.
-- $1 run, $2 fencing token, $3 seq, $4 output, $5 only when due, $6 worker id
-- owned = 0: the lease is gone. owned = 1 and completed = 0: not due yet.

with guard as (
  select id, tenant_id from tenaz.runs
  where id = $1 and fencing_token = $2 and status = 'running'
  for share
), done as (
  update tenaz.steps s
  set status = 'completed', output = $4, completed_at = now(), fencing_token = $2
  from guard
  where s.run_id = guard.id and s.seq = $3 and s.status = 'pending'
    and (not $5::boolean or (s.wake_at is not null and s.wake_at <= now()))
  returning s.run_id, s.seq, s.name, s.kind
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, seq, fencing_token, worker_id, data)
  select guard.tenant_id, done.run_id, 'step_completed', done.seq, $2, $6,
         jsonb_build_object('name', done.name, 'kind', done.kind)
  from done join guard on guard.id = done.run_id
)
select (select count(*) from guard)::int as owned, (select count(*) from done)::int as completed, now() as db_now;
