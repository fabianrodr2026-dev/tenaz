-- Store a signal. A repeated (run, name, dedup key) is ignored. $1 run, $2 name, $3 payload, $4 dedup key

insert into tenaz.signals (run_id, name, payload, dedup_key) values ($1, $2, $3, $4)
on conflict (run_id, name, dedup_key) do nothing
returning id;
