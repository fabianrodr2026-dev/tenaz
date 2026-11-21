-- How many attempts each step of a run has used, with the last error (3.8). Replay continues counting from here.
-- $1 run

select distinct on (seq) seq, attempt, error, failed_at
from tenaz.step_attempts
where run_id = $1
order by seq, attempt desc;
