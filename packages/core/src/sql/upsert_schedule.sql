-- Create a schedule, or replace one by (tenant, namespace, name) (3.9). A null paused keeps the current value.
-- $1 tenant, $2 namespace, $3 name, $4 cron, $5 time zone, $6 workflow, $7 version, $8 input, $9 queue,
-- $10 priority, $11 next fire time, $12 paused

insert into tenaz.schedules (tenant_id, namespace, name, cron, timezone, workflow_name, workflow_version, input, queue, priority, next_fire_at, paused)
values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, coalesce($12::boolean, false))
on conflict (tenant_id, namespace, name) do update
set cron = excluded.cron, timezone = excluded.timezone, workflow_name = excluded.workflow_name,
    workflow_version = excluded.workflow_version, input = excluded.input, queue = excluded.queue,
    priority = excluded.priority, next_fire_at = excluded.next_fire_at,
    paused = coalesce($12::boolean, tenaz.schedules.paused), updated_at = now()
returning id, tenant_id, namespace, name, cron, timezone, workflow_name, workflow_version, input, queue, priority, next_fire_at, paused, last_fired_at, created_at;
