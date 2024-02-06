-- Has any of these children finished? Run after taking the parent's lock, in its own statement (3.7).
-- $1 parent run, $2 the children's idempotency keys

select 1 from tenaz.runs
where parent_run_id = $1 and idempotency_key = any($2::text[]) and status in ('succeeded', 'failed', 'cancelled')
limit 1;
