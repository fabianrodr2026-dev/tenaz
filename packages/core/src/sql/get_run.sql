-- One run by id, for clients, the console and tests.

select id, tenant_id, namespace, queue, workflow_name, workflow_version, status, input, output, error,
       idempotency_key, parent_run_id, priority, available_at, lease_owner, lease_expires_at,
       fencing_token, claims, recoveries, max_recoveries, cancel_requested, created_at, started_at, finished_at,
       trace_context
from tenaz.runs
where id = $1;
