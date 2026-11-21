-- Every saved step of a run, loaded once when a worker claims it (3.6). $1 run

select seq, name, kind, status, output, error, wake_at
from tenaz.steps
where run_id = $1
order by seq;
