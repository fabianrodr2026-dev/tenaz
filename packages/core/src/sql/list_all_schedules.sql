-- Every schedule, with its tenant's name, for the console.

select s.id, s.tenant_id, t.name as tenant_name, s.namespace, s.name, s.cron, s.timezone, s.workflow_name,
       s.workflow_version, s.input, s.queue, s.priority, s.next_fire_at, s.paused, s.last_fired_at, s.created_at
from tenaz.schedules s join tenaz.tenants t on t.id = s.tenant_id
order by t.name, s.namespace, s.name;
