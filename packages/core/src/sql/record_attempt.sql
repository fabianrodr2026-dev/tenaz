-- Record one failed attempt of a step (3.8), guarded by the fencing token like a checkpoint.
-- Only the lease holder writes attempts, so numbering them from the current maximum is safe.
-- $1 run, $2 fencing token, $3 seq, $4 error, $5 worker id

with guard as (
  select id, tenant_id from tenaz.runs
  where id = $1 and fencing_token = $2 and status = 'running'
  for share
), attempt as (
  insert into tenaz.step_attempts (run_id, seq, attempt, error)
  select id, $3,
         coalesce((select max(a.attempt) from tenaz.step_attempts a where a.run_id = $1 and a.seq = $3), 0) + 1,
         $4
  from guard
  returning run_id, seq, attempt
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, seq, fencing_token, worker_id, data)
  select guard.tenant_id, attempt.run_id, 'step_attempt_failed', attempt.seq, $2, $5,
         jsonb_build_object('attempt', attempt.attempt)
  from attempt join guard on guard.id = attempt.run_id
)
select attempt from attempt;
