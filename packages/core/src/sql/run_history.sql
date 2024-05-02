-- A run's history log in order: what happened to it, and which worker and token did it. $1 run

select id, type, seq, fencing_token, worker_id, data, at from tenaz.history where run_id = $1 order by id;
