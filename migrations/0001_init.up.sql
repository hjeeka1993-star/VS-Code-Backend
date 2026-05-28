-- 0001_init.up.sql — creates the initial schema.

create table customers (
  id            uuid primary key,
  name          text not null,
  email         text,
  phone         text,
  created_at    timestamptz not null default now()
);

create table addresses (
  id            uuid primary key,
  line          text not null unique,
  market        text not null,
  serviceable   boolean not null,
  address_type  text not null,
  roe           text
);

create table plans (
  plan_id       text primary key,
  name          text not null,
  price_cents   int  not null
);

create table agents (
  agent_id      text primary key,
  name          text not null
);

create table orders (
  id            text primary key,          -- e.g., S-223089
  customer_id   uuid not null references customers(id),
  address_id    uuid not null references addresses(id),
  plan_id       text not null references plans(plan_id),
  agent_id      text not null references agents(agent_id),
  status        text not null,             -- PENDING | VALIDATED | SCHEDULED | HANDED_OFF
  fulfillment   jsonb,                     -- slot, region, special instructions
  created_at    timestamptz not null default now(),
  updated_at    timestamptz not null default now()
);

create table work_orders (
  id            text primary key,          -- WO-...
  order_id      text not null references orders(id),
  job_type      text not null,             -- e.g., ResDropInstall
  skedulo_status text,
  scheduled_at  timestamptz,
  created_at    timestamptz not null default now()
);

-- Lets POST /v1/orders be retried safely with an Idempotency-Key header.
create table idempotency (
  key           text primary key,
  order_id      text not null,
  created_at    timestamptz not null default now()
);

create index orders_customer_id_idx on orders(customer_id);
create index work_orders_order_id_idx on work_orders(order_id);
