-- Lets the repair sweep (wake_stranded.sql) read only the runs that are waiting.

create index runs_waiting_idx on tenaz.runs (id) where status = 'waiting';
