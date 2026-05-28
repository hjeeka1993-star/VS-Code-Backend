-- 0002_cases.down.sql — undoes 0002_cases.up.sql (children first).

drop index if exists communications_case_id_idx;
drop table if exists communications;

drop index if exists cases_order_id_idx;
drop index if exists cases_sla_open_idx;
drop index if exists cases_queue_status_idx;
drop table if exists cases;

drop table if exists queues;
