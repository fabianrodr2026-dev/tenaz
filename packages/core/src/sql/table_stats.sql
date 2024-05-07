-- Live and dead rows of the tenaz tables (6.4, 7.1). Dead rows pile up when cleanup is blocked.

select relname as "table", n_live_tup::bigint as live, n_dead_tup::bigint as dead, last_autovacuum
from pg_stat_user_tables
where schemaname = 'tenaz'
order by relname;
