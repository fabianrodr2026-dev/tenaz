-- The signal that already holds a dedup key. $1 run, $2 name, $3 dedup key

select id from tenaz.signals where run_id = $1 and name = $2 and dedup_key = $3;
