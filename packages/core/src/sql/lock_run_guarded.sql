-- A waiting run's worker locks its run first, with the token check (3.7). Zero rows: the lease is gone.
-- $1 run, $2 fencing token

select id, tenant_id from tenaz.runs
where id = $1 and fencing_token = $2 and status = 'running'
for update;
