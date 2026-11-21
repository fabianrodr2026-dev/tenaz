-- Unfinished runs by queue and status, for metrics and the console (6.4).

select queue, status, count(*)::int as count
from tenaz.runs
where status in ('pending', 'running', 'sleeping', 'waiting')
group by queue, status
order by queue, status;
