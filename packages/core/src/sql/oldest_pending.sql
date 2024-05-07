-- How long the oldest claimable run of each queue has been waiting for a worker, in seconds (6.4).

select queue, extract(epoch from now() - min(available_at))::float8 as seconds
from tenaz.runs
where status in ('pending', 'sleeping', 'waiting') and available_at <= now()
group by queue
order by queue;
