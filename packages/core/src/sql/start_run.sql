-- Start a run (3.5). Zero rows back means the idempotency key exists: run find_run_by_key.sql for its id.
-- The history row and the NOTIFY commit with the insert, so a listener never hears about a run it cannot see.
-- $1 tenant, $2 namespace, $3 queue, $4 workflow, $5 version, $6 input, $7 idempotency key, $8 priority,
-- $9 trace context

with created as (
  insert into tenaz.runs (tenant_id, namespace, queue, workflow_name, workflow_version, input, idempotency_key, priority, trace_context)
  values ($1, $2, $3, $4, $5, $6, $7, $8, $9)
  on conflict (tenant_id, namespace, idempotency_key) do nothing
  returning id, tenant_id, queue
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, data)
  select tenant_id, id, 'run_created', jsonb_build_object('workflow', $4::text, 'version', $5::text, 'queue', queue)
  from created
)
select id, pg_notify('tenaz_runs', queue)::text as notified from created;
