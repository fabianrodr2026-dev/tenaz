-- Ask a run, and the children it waits for, to cancel (3.8). Parents are locked before children (by depth),
-- which rules out deadlocks with finishing children. Sleeping and waiting runs become pending, so a worker
-- picks them up and delivers the cancellation; a worker about to suspend re-checks cancel_requested.
-- $1 run, $2 reason

with recursive tree as (
  select id, 0 as depth from tenaz.runs where id = $1
  union all
  select r.id, t.depth + 1 from tenaz.runs r join tree t on r.parent_run_id = t.id
), locked as (
  select r.id from tenaz.runs r join tree t on t.id = r.id
  where r.status not in ('succeeded', 'failed', 'cancelled')
  order by t.depth
  for update of r
), requested as (
  update tenaz.runs r
  set cancel_requested = true,
      status       = case when r.status in ('sleeping', 'waiting') then 'pending' else r.status end,
      available_at = case when r.status in ('sleeping', 'waiting') then now() else r.available_at end
  from locked
  where r.id = locked.id and not r.cancel_requested
  returning r.id, r.tenant_id, r.queue, r.status
), logged as (
  insert into tenaz.history (tenant_id, run_id, type, data)
  select tenant_id, id, 'cancel_requested', case when $2::text is null then '{}'::jsonb else jsonb_build_object('reason', $2::text) end
  from requested
)
select id, status, pg_notify('tenaz_runs', queue)::text as notified from requested;
