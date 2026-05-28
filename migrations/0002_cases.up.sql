-- 0002_cases.up.sql — adds case management (cases, queues, communications).

create table queues (
  id      text primary key,         -- e.g. 'default', 'london-install'
  name    text not null,
  market  text                       -- nullable; used by future routing rules
);

create table cases (
  id            text primary key,    -- CASE-XXXXXX
  case_type     text not null,       -- e.g. 'OrderFollowUp'
  order_id      text references orders(id),
  customer_id   uuid references customers(id),
  queue_id      text not null references queues(id),
  status        text not null,       -- OPEN | IN_PROGRESS | CLOSED | CANCELLED
  priority      text not null default 'NORMAL',
  subject       text not null,
  description   text,
  created_at    timestamptz not null default now(),
  updated_at    timestamptz not null default now(),
  sla_due_at    timestamptz not null,
  escalated_at  timestamptz,
  closed_at     timestamptz
);

create index cases_queue_status_idx on cases (queue_id, status);
-- partial index: only the cases the SLA ticker actually needs to scan
create index cases_sla_open_idx on cases (sla_due_at)
  where status not in ('CLOSED','CANCELLED');
create index cases_order_id_idx on cases (order_id);

create table communications (
  id                  uuid primary key,
  case_id             text not null references cases(id),
  order_id            text references orders(id),
  channel             text not null,                  -- EMAIL | SMS
  direction           text not null default 'OUTBOUND',
  recipient           text not null,
  subject             text,
  body                text not null,
  status              text not null,                  -- SENT | FAILED | QUEUED
  provider_message_id text,
  created_at          timestamptz not null default now()
);

create index communications_case_id_idx on communications (case_id);
