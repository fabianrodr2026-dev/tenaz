-- The first statement of a ctx.tx transaction (3.5). The share lock is held until commit, so no claim or
-- reaper can change the run's token while the step's SQL runs. Zero rows: the lease is gone.
-- $1 run, $2 fencing token

select id from tenaz.runs
where id = $1 and fencing_token = $2 and status = 'running'
for share;
