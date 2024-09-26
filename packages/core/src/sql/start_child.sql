-- Start a run from inside a workflow (3.7), in the parent's tenant and namespace, with the idempotency key
-- <parent>:<seq>: a replay finds the same run instead of starting a second one.
-- $1 parent run, $2 idempotency key, $3 workflow, $4 version, $5 input, $6 queue (null: the parent's),
-- $7 priority, $8 attach (true: ctx.child, the child wakes the parent when it finishes; false: ctx.start)

with parent as (
  select tenant_id, namespace, queue, trace_context from tenaz.runs where id = $1
), created as (
  insert into tenaz.runs (tenant_id, namespace, queue, workflow_name, workflow_version, input, idempotency_key, priority, parent_run_id, trace_context)
  select tenant_id, namespace, coalesce($6::text, queue), $3, $4, $5, $2, $7, case when $8::boolean then $1::uuid end, trace_context
  from parent
  on conflict (tenant_id, namespace, idempotency_key) do nothing
  returning id, tenant_id, queue
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, data)
  select tenant_id, id, 'run_created',
         jsonb_build_object('workflow', $3::text, 'version', $4::text, 'queue', queue, 'started_by', $1::text)
  from created
)
select id, true as created, pg_notify('tenaz_runs', queue)::text as notified from created
union all
select r.id, false, null from tenaz.runs r join parent p on r.tenant_id = p.tenant_id and r.namespace = p.namespace
where r.idempotency_key = $2 and not exists (select 1 from created);
