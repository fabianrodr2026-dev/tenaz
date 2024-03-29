-- Repair (3.7): wake waiting runs that already have what they wait for. A wake-up can be lost if a connection
-- dies after a child's finish commits but before its parent is woken. Like the reaper, any worker runs this;
-- a woken run re-checks under its own lock, so waking one too many is harmless. $1 how many at most

with stranded as (
  select p.id from tenaz.runs p
  where p.status = 'waiting'
    and exists (
      select 1 from tenaz.steps s
      where s.run_id = p.id and s.status = 'pending'
        and (
          (s.kind = 'child' and exists (
            select 1 from tenaz.runs c
            where c.parent_run_id = p.id and c.idempotency_key = p.id::text || ':' || s.seq
              and c.status in ('succeeded', 'failed', 'cancelled')))
          or (s.kind = 'wait' and exists (
            select 1 from tenaz.signals g
            where g.run_id = p.id and g.name = s.name and g.consumed_by_seq is null))
        )
    )
  limit $1
  for update of p skip locked
), woke as (
  update tenaz.runs r set status = 'pending', available_at = now()
  from stranded
  where r.id = stranded.id and r.status = 'waiting'
  returning r.id, r.tenant_id, r.queue
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, data)
  select tenant_id, id, 'run_woken', '{"by":"repair"}'::jsonb from woke
)
select id, pg_notify('tenaz_runs', queue)::text as notified from woke;
