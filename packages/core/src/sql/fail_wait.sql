-- Fail a pending wait step, e.g. a child step whose child failed (3.7), guarded by the fencing token.
-- $1 run, $2 fencing token, $3 seq, $4 error, $5 worker id. owned = 0: the lease is gone.

with guard as (
  select id, tenant_id from tenaz.runs
  where id = $1 and fencing_token = $2 and status = 'running'
  for share
), done as (
  update tenaz.steps s
  set status = 'failed', error = $4, completed_at = now(), fencing_token = $2
  from guard
  where s.run_id = guard.id and s.seq = $3 and s.status = 'pending'
  returning s.run_id, s.seq, s.name, s.kind
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, seq, fencing_token, worker_id, data)
  select guard.tenant_id, done.run_id, 'step_failed', done.seq, $2, $5, jsonb_build_object('name', done.name, 'kind', done.kind)
  from done join guard on guard.id = done.run_id
)
select (select count(*) from guard)::int as owned, (select count(*) from done)::int as completed;
