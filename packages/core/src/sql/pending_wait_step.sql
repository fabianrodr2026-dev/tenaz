-- A pending wait step and whether its timeout has passed, by database time. $1 run, $2 seq

select wake_at, (wake_at is not null and wake_at <= now()) as due, now() as db_now
from tenaz.steps
where run_id = $1 and seq = $2 and status = 'pending';
