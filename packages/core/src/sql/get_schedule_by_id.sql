-- One schedule by id. $1 schedule

select id, tenant_id, namespace, name, cron, timezone, workflow_name, workflow_version, input, queue, priority,
       next_fire_at, paused, last_fired_at, created_at
from tenaz.schedules where id = $1;
