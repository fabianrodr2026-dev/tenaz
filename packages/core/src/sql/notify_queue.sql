-- Tell listening workers a queue has work. Only a hint: workers poll as well. $1 queue

select pg_notify('tenaz_runs', $1);
