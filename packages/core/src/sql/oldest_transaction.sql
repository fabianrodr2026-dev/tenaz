-- The age of the oldest open transaction in this database, in seconds (7.1). A long one blocks cleanup of dead
-- rows everywhere, which slowly makes claims slower.

select coalesce(max(extract(epoch from now() - xact_start)), 0)::float8 as seconds
from pg_stat_activity
where datname = current_database() and state <> 'idle' and xact_start is not null and pid <> pg_backend_pid();
