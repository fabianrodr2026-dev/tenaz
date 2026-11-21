-- A signal sender locks the run first (3.7, the lost-wakeup rule). $1 run

select id, tenant_id, queue, status from tenaz.runs where id = $1 for update;
