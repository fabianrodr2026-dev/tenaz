-- The run that already holds an idempotency key. $1 tenant, $2 namespace, $3 idempotency key

select id from tenaz.runs
where tenant_id = $1 and namespace = $2 and idempotency_key = $3;
