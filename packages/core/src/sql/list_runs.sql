-- Runs for listings, newest first. A null filter matches everything.
-- $1 tenant, $2 status, $3 workflow, $4 queue, $5 limit

select id, tenant_id, namespace, queue, workflow_name, workflow_version, status, input, output, error,
       idempotency_key, parent_run_id, priority, available_at, lease_owner, lease_expires_at,
       fencing_token, claims, recoveries, max_recoveries, cancel_requested, created_at, started_at, finished_at,
       trace_context
from tenaz.runs
where ($1::uuid is null or tenant_id = $1)
  and ($2::text is null or status = $2)
  and ($3::text is null or workflow_name = $3)
  and ($4::text is null or queue = $4)
order by created_at desc, id desc
limit $5;
