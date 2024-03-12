-- Every schedule of a tenant and namespace. $1 tenant, $2 namespace

select id, tenant_id, namespace, name, cron, timezone, workflow_name, workflow_version, input, queue, priority, next_fire_at, paused, last_fired_at, created_at
from tenaz.schedules where tenant_id = $1 and namespace = $2 order by name;
