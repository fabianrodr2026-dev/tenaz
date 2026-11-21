-- Wake a run that is waiting, under the lock taken by lock_run.sql (3.7). $1 run

update tenaz.runs set status = 'pending', available_at = now()
where id = $1 and status = 'waiting'
returning id;
