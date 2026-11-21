-- The run a child belongs to, if any. $1 run

select parent_run_id from tenaz.runs where id = $1;
