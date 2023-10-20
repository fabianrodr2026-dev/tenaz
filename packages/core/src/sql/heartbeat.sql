-- Heartbeat (3.5). Any run not returned has been lost: abort its execution.
-- $1 run ids, $2 their fencing tokens (parallel arrays), $3 lease in milliseconds

update tenaz.runs set lease_expires_at = now() + $3::float8 * interval '1 millisecond'
where (id, fencing_token) in (select * from unnest($1::uuid[], $2::bigint[])) and status = 'running'
returning id, cancel_requested;
