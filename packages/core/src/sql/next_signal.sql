-- The oldest signal of a name nobody has consumed yet. $1 run, $2 name

select id, payload from tenaz.signals
where run_id = $1 and name = $2 and consumed_by_seq is null
order by created_at, id
limit 1;
