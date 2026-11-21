-- The last failed step of a run: where a retry starts again (3.8). $1 run

select max(seq) as seq from tenaz.steps where run_id = $1 and status = 'failed';
