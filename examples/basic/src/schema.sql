-- The example shop's own tables. Tenaz keeps its tables in the tenaz schema of the same database,
-- which is what lets ctx.tx change these tables and save its checkpoint in one transaction.

create schema if not exists shop;

create table if not exists shop.stock (
  sku       text primary key,
  available int  not null check (available >= 0)
);

create table if not exists shop.reservations (
  order_id text primary key,
  sku      text not null references shop.stock (sku),
  quantity int  not null,
  released boolean not null default false
);

-- The fake payment provider and mailer deduplicate on the step's idempotency key, like real ones should.
create table if not exists shop.payments (
  idempotency_key text primary key,
  order_id        text not null,
  amount_minor    bigint not null,
  refunded        boolean not null default false,
  created_at      timestamptz not null default now()
);

create table if not exists shop.emails (
  idempotency_key text primary key,
  recipient       text not null,
  subject         text not null
);
