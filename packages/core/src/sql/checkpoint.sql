-- Checkpoint a step (3.5). Zero rows back means this run is no longer yours: stop and write nothing else.
-- The for share lock makes this wait for any claim or reaper update on the run, then re-check the token.
-- $1 run, $2 fencing token, $3 seq, $4 name, $5 kind, $6 status ('completed' or 'failed'),
-- $7 output, $8 error, $9 worker id

with guard as (
  select id, tenant_id from tenaz.runs
  where id = $1 and fencing_token = $2 and status = 'running'
  for share
), written as (
  insert into tenaz.steps (run_id, seq, name, kind, status, output, error, fencing_token, completed_at)
  select id, $3, $4, $5, $6, $7, $8, $2, now() from guard
  on conflict (run_id, seq) do nothing
  returning run_id, seq, output
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, seq, fencing_token, worker_id, data)
  select guard.tenant_id, written.run_id,
         case when $6::text = 'completed' then 'step_completed' else 'step_failed' end,
         written.seq, $2, $9, jsonb_build_object('name', $4::text, 'kind', $5::text)
  from written join guard on guard.id = written.run_id
)
select seq, output from written;
