-- Delete a schedule. Runs it already started carry on. $1 tenant, $2 namespace, $3 name

delete from tenaz.schedules where tenant_id = $1 and namespace = $2 and name = $3 returning id;
