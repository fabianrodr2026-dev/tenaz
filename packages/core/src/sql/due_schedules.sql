-- Schedules whose next slot has come (3.9). skip locked lets every worker tick at once; the run's idempotency key
-- sched:<id>:<slot> still allows one run per slot. $1 how many at most

select id, tenant_id, namespace, name, cron, timezone, workflow_name, workflow_version, input, queue, priority,
       next_fire_at, now() as db_now
from tenaz.schedules
where not paused and next_fire_at <= now()
order by next_fire_at
limit $1
for update skip locked;
