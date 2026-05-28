-- 0001_init.down.sql — undoes 0001_init.up.sql.
-- Dropped in reverse dependency order (children before parents).

drop index if exists work_orders_order_id_idx;
drop index if exists orders_customer_id_idx;

drop table if exists idempotency;
drop table if exists work_orders;
drop table if exists orders;
drop table if exists agents;
drop table if exists plans;
drop table if exists addresses;
drop table if exists customers;
