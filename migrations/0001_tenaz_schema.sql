-- Tenaz schema: runs, steps, attempts, signals, schedules and the history log.
-- uuidv7() needs PostgreSQL 18.

create schema tenaz;

create table tenaz.tenants (
  id          uuid primary key default uuidv7(),
  name        text not null unique,
  created_at  timestamptz not null default now()
);

create table tenaz.runs (
  id                uuid primary key default uuidv7(),
  tenant_id         uuid not null references tenaz.tenants(id),
  namespace         text not null default 'default',
  queue             text not null default 'default',
  workflow_name     text not null,
  workflow_version  text not null,
  status            text not null default 'pending'
    check (status in ('pending','running','sleeping','waiting','succeeded','failed','cancelled')),
  input             jsonb not null default 'null',
  output            jsonb,
  error             jsonb,
  idempotency_key   text,
  parent_run_id     uuid references tenaz.runs(id),
  priority          int not null default 0,
  available_at      timestamptz default now(),   -- null means "wait with no timeout"
  lease_owner       uuid,
  lease_expires_at  timestamptz,
  fencing_token     bigint not null default 0,
  claims            int not null default 0,
  recoveries        int not null default 0,
  max_recoveries    int not null default 10,
  cancel_requested  boolean not null default false,
  created_at        timestamptz not null default now(),
  started_at        timestamptz,
  finished_at       timestamptz,
  unique (tenant_id, namespace, idempotency_key),
  check ((status = 'running') = (lease_owner is not null))
);

create index runs_claim_idx on tenaz.runs (queue, priority desc, available_at, id)
  where status in ('pending','sleeping','waiting');
create index runs_lease_idx  on tenaz.runs (lease_expires_at) where status = 'running';
create index runs_tenant_idx on tenaz.runs (tenant_id, created_at desc);
create index runs_parent_idx on tenaz.runs (parent_run_id) where parent_run_id is not null;

create table tenaz.steps (
  run_id        uuid not null references tenaz.runs(id) on delete cascade,
  seq           int  not null,
  name          text not null,
  kind          text not null check (kind in ('step','tx','sleep','wait','child','patch')),
  status        text not null check (status in ('pending','completed','failed')),
  output        jsonb,
  error         jsonb,
  wake_at       timestamptz,
  fencing_token bigint not null,          -- token of the lease that wrote this row
  created_at    timestamptz not null default now(),
  completed_at  timestamptz,
  primary key (run_id, seq)
);

create table tenaz.step_attempts (
  run_id     uuid not null references tenaz.runs(id) on delete cascade,
  seq        int  not null,
  attempt    int  not null,
  error      jsonb not null,
  failed_at  timestamptz not null default now(),
  primary key (run_id, seq, attempt)
);

create table tenaz.signals (
  id              uuid primary key default uuidv7(),
  run_id          uuid not null references tenaz.runs(id) on delete cascade,
  name            text not null,
  payload         jsonb not null default 'null',
  dedup_key       text,
  consumed_by_seq int,
  created_at      timestamptz not null default now(),
  unique (run_id, name, dedup_key)
);
create index signals_pending_idx on tenaz.signals (run_id, name, created_at) where consumed_by_seq is null;

create table tenaz.schedules (
  id               uuid primary key default uuidv7(),
  tenant_id        uuid not null references tenaz.tenants(id),
  namespace        text not null default 'default',
  name             text not null,
  cron             text not null,
  timezone         text not null default 'UTC',
  workflow_name    text not null,
  workflow_version text not null,
  input            jsonb not null default 'null',
  next_fire_at     timestamptz not null,
  paused           boolean not null default false,
  unique (tenant_id, namespace, name)
);

-- Append-only log. The invariant checker and the console timeline read it.
create table tenaz.history (
  id            bigint generated always as identity primary key,
  tenant_id     uuid not null,
  run_id        uuid not null,
  type          text not null,   -- run_created, run_claimed, step_completed, step_failed, lease_lost, ...
  seq           int,
  fencing_token bigint,
  worker_id     uuid,
  data          jsonb,
  at            timestamptz not null default clock_timestamp()
);
create index history_run_idx on tenaz.history (run_id, id);
