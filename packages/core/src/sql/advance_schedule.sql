-- Move a schedule past the slot it just fired. $1 schedule, $2 next fire time, $3 slot fired, $4 pause (no next slot)

update tenaz.schedules
set next_fire_at = $2, last_fired_at = $3, paused = paused or $4, updated_at = now()
where id = $1;
