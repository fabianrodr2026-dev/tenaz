-- How long the oldest claimable run of each queue has been waiting for a worker, in seconds (6.4).
-- Never below zero, even if the system clock steps back a little between transactions.

select queue, greatest(0, extract(epoch from now() - min(available_at)))::float8 as seconds
from tenaz.runs
where status in ('pending', 'sleeping', 'waiting') and available_at <= now()
group by queue
order by queue;
