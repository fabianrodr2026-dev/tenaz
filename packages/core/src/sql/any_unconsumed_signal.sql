-- Is there a signal for any of these names nobody has consumed? Run after taking the run's lock, in its own
-- statement, so it sees every signal committed before the lock was granted. $1 run, $2 names

select 1 from tenaz.signals
where run_id = $1 and consumed_by_seq is null and name = any($2::text[])
limit 1;
