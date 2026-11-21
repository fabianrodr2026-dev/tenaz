-- A child run started by ctx.child. $1 parent run, $2 the child's idempotency key

select id, status, output, error from tenaz.runs where parent_run_id = $1 and idempotency_key = $2;
