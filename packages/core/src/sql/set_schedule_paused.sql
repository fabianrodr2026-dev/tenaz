-- Pause or resume a schedule. Resuming sets the next fire time from now. $1 tenant, $2 namespace, $3 name,
-- $4 paused, $5 next fire time (null: unchanged)

update tenaz.schedules
set paused = $4, next_fire_at = coalesce($5, next_fire_at), updated_at = now()
where tenant_id = $1 and namespace = $2 and name = $3
returning id, tenant_id, namespace, name, cron, timezone, workflow_name, workflow_version, input, queue, priority, next_fire_at, paused, last_fired_at, created_at;
