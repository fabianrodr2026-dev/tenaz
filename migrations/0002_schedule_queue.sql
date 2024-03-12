-- Schedules start runs on a queue with a priority, and remember the last slot they fired (design 3.9).

alter table tenaz.schedules
  add column queue         text        not null default 'default',
  add column priority      int         not null default 0,
  add column last_fired_at timestamptz,
  add column created_at    timestamptz not null default now(),
  add column updated_at    timestamptz not null default now();

create index schedules_due_idx on tenaz.schedules (next_fire_at) where not paused;
