# AGENTS.md — Order Intake Backend (Go + Kafka + Postgres)

Lightweight backend for the Omni Fiber **Phone Call / Order** frontend. Written in Go, uses **PostgreSQL** for storage and **Kafka** for events. Everything runs locally via `docker compose` — no cloud servers.

Pairs with the frontend `AGENTS.md`. Scope still excludes Payment + Wrap up.

---

## What this app does

Serves the order intake API the frontend talks to during a phone call, and publishes domain events to Kafka so other (future) services can consume them.

Synchronous in the request path: serviceability lookup, contact save, plan list, slot search, order create (writes Postgres + publishes `order.created`).

Async (Kafka consumers, same binary for now, separate process later): `order.scheduled` after a slot is confirmed, `order.handed_off` once the work order is created in our mock Skedulo store.

---

## Stack

| Layer        | Choice                                     | Why                                           |
|--------------|--------------------------------------------|-----------------------------------------------|
| Language     | Go 1.22+                                   | Single binary, fast startup, easy to ship.    |
| HTTP router  | `chi` (`github.com/go-chi/chi/v5`)         | Stdlib-shaped, no magic, middleware-friendly. |
| DB driver    | `pgx/v5` (`github.com/jackc/pgx/v5`)       | Best-in-class Postgres driver for Go.         |
| Migrations   | `golang-migrate`                            | Plain SQL files, runs in CI and locally.      |
| Database     | **PostgreSQL 16**                           | Free, open source, JSONB, mature.             |
| Kafka client | `segmentio/kafka-go`                        | Pure Go, no CGO, simple API.                  |
| Kafka broker | **Apache Kafka 3.7 (KRaft mode)**           | No ZooKeeper. Single-node in dev.             |
| Config       | `envconfig` (`github.com/kelseyhightower/envconfig`) | Twelve-factor.                       |
| Logging      | `slog` (stdlib)                             | JSON logs, no dependency.                     |
| Tests        | `testing` + `testcontainers-go`             | Spin Postgres + Kafka for integration tests.  |

All open source. Apache 2.0 / MIT / PostgreSQL License.

---

## Run locally

```bash
# 1. Start Postgres + Kafka (single node each, KRaft, no ZK)
docker compose up -d

# 2. Run migrations
make migrate-up

# 3. Seed sample data
make seed

# 4. Run the API
go run ./cmd/api
```

API on `http://localhost:8000`. Kafka on `localhost:9092`. Postgres on `localhost:5432` (db `orders`, user `orders`, password `orders` — dev only).

`make` shortcuts:

```
make up         # docker compose up -d
make down       # docker compose down -v   (wipes volumes)
make migrate-up
make seed
make api        # go run ./cmd/api
make worker     # go run ./cmd/worker
make test
```

---

## Repo layout

```
order-intake-backend/
├── cmd/
│   ├── api/main.go            # HTTP server entrypoint
│   └── worker/main.go         # Kafka consumer entrypoint
├── internal/
│   ├── http/                  # chi handlers, request/response structs
│   │   ├── serviceability.go
│   │   ├── contacts.go
│   │   ├── plans.go
│   │   ├── slots.go
│   │   └── orders.go
│   ├── domain/                # Pure business types + state machine
│   │   ├── order.go
│   │   └── state.go
│   ├── store/                 # Postgres repositories (pgx)
│   │   ├── orders.go
│   │   ├── customers.go
│   │   └── catalog.go
│   ├── events/                # Kafka producer + consumer plumbing
│   │   ├── publisher.go
│   │   ├── consumer.go
│   │   └── topics.go
│   ├── config/config.go       # envconfig struct
│   └── seed/seed.go           # Loads sample data on `make seed`
├── migrations/                # 0001_init.up.sql, 0001_init.down.sql, ...
├── deploy/
│   ├── docker-compose.yml     # Postgres + Kafka (KRaft)
│   └── Dockerfile             # For when we do deploy somewhere
├── testdata/                  # JSON fixtures used by `seed` and tests
│   ├── addresses.json
│   ├── plans.json
│   └── agents.json
├── Makefile
├── go.mod
└── AGENTS.md                  # This file
```

**Layering rule:** `http → domain`, `http → store`, `http → events`. `domain` imports nothing from `store`, `http`, or `events`. Enforced by `go vet` + a small `internal/` boundary check in CI.

---

## docker-compose.yml (sketch)

```yaml
services:
  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_DB: orders
      POSTGRES_USER: orders
      POSTGRES_PASSWORD: orders
    ports: ["5432:5432"]
    volumes: ["pgdata:/var/lib/postgresql/data"]

  kafka:
    image: bitnami/kafka:3.7
    environment:
      KAFKA_CFG_NODE_ID: "1"
      KAFKA_CFG_PROCESS_ROLES: "controller,broker"
      KAFKA_CFG_LISTENERS: "PLAINTEXT://:9092,CONTROLLER://:9093"
      KAFKA_CFG_ADVERTISED_LISTENERS: "PLAINTEXT://localhost:9092"
      KAFKA_CFG_CONTROLLER_QUORUM_VOTERS: "1@kafka:9093"
      KAFKA_CFG_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_CFG_AUTO_CREATE_TOPICS_ENABLE: "true"
    ports: ["9092:9092"]

volumes:
  pgdata:
```

Two containers. KRaft (no ZooKeeper). Auto-create topics on, so dev "just works."

---

## HTTP endpoints (matches frontend flow)

| Method | Path                              | Purpose                                                      |
|--------|-----------------------------------|--------------------------------------------------------------|
| GET    | `/v1/health`                      | Liveness                                                     |
| POST   | `/v1/serviceability/check`        | `{ address }` → `{ serviceable, market, addressType, roe }`  |
| GET    | `/v1/agents/{id}`                 | Agent / Tech ID lookup (e.g., `100010` → *Prasanna Kadali*)  |
| POST   | `/v1/contacts`                    | Save phone / email / preferences / marketing                 |
| GET    | `/v1/plans`                       | Catalog (500 Mbps, 1 Gbps, ...)                              |
| POST   | `/v1/slots/search`                | `{ jobType, earliest, latest, region }` → slots              |
| POST   | `/v1/orders`                      | Create order → `{ orderId: "S-223089", status: "PENDING" }`  |
| GET    | `/v1/orders/{customerId}`         | Product orders for the customer's grid                       |
| GET    | `/v1/work-orders/{customerId}`    | Skedulo-style work orders                                    |

JSON in, JSON out. CORS open for `http://localhost:5173` (Vite default) — set via `CORS_ORIGINS` env.

---

## Kafka topics

| Topic                       | Producer  | Consumer(s)                   | Payload                                  |
|-----------------------------|-----------|-------------------------------|------------------------------------------|
| `order.created`             | API       | worker (writes work order)    | `{ orderId, customerId, planId, ... }`   |
| `order.scheduled`           | worker    | (future: notifications)       | `{ orderId, slotId, scheduledAt }`       |
| `order.handed_off`          | worker    | (future: fulfillment)         | `{ orderId, workOrderId }`               |

- One partition in dev, three in any non-dev env.
- Keys = `customerId` so per-customer ordering holds.
- Values = JSON for now (no schema registry). When we add one, switch to Avro + Confluent registry.

---

## Postgres schema (initial)

```sql
-- migrations/0001_init.up.sql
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

create index orders_customer_id_idx on orders(customer_id);
create index work_orders_order_id_idx on work_orders(order_id);
```

Order IDs are `S-XXXXXX` to match what the UI shows (e.g., `S-223089`). Generated as `"S-" + random(100000,999999)` for the mock; collision is checked once and retried.

---

## Sample / seed data

`make seed` reads `testdata/*.json` and inserts via `internal/seed/seed.go`. Idempotent (`on conflict do nothing`).

`testdata/addresses.json` includes the address from the UI recording so the demo flow always works:

```json
[
  {
    "line": "1 SWEATLAND AVE, LONDON OH 43140-1235",
    "market": "London",
    "serviceable": true,
    "addressType": "RESIDENTIAL",
    "roe": null
  }
]
```

`testdata/plans.json`:

```json
[
  { "planId": "F0032580888OMNI500MREG2024",  "name": "500 Mbps Internet", "priceCents": 5000 },
  { "planId": "F0032580888OMNI1000MREG2024", "name": "1 Gbps Internet",   "priceCents": 7000 }
]
```

`testdata/agents.json`:

```json
[
  { "agentId": "100010", "name": "Prasanna Kadali" },
  { "agentId": "100011", "name": "Jeeka UAT" }
]
```

---

## Conventions

- **Errors:** return `error`, never panic in request paths. HTTP handlers map domain errors to status codes in one place (`internal/http/errors.go`).
- **Context:** every store and Kafka call takes `ctx context.Context` (first arg).
- **Repos:** all SQL lives in `internal/store/`. No `pgxpool.Query` outside that package.
- **Events:** publish after the DB commit, inside the same handler. If publish fails, log + return 5xx — the row exists, but we surface the error so the frontend can retry idempotently.
- **Idempotency:** `POST /v1/orders` honors an `Idempotency-Key` header (stored in a small `idempotency` table, 24h TTL via cron).
- **Logs:** `slog` JSON, fields `order_id`, `customer_id`, `agent_id` whenever in scope. No PII (no email, no full address).

---

## Don'ts

- **Don't bypass the repo layer.** No `db.Query` in handlers.
- **Don't publish events before commit.** Order has to exist when consumers read it.
- **Don't add ORMs.** `pgx` + handwritten SQL only.
- **Don't introduce Confluent / Schema Registry yet.** JSON values until we outgrow it.
- **Don't build Payment / Wrap up.** Out of scope, same as the frontend AGENTS.md.
- **Don't change response shapes without coordinating with the frontend AGENTS.md.**

---

## Common tasks

- **New endpoint** — add a handler in `internal/http/`, wire it in `cmd/api/main.go`'s router, add a repo method in `internal/store/`, write a table-driven test.
- **New event** — add a constant in `internal/events/topics.go`, a publish helper, a consumer in `cmd/worker/main.go`. Producer key = `customerId`.
- **New migration** — `migrate create -ext sql -dir migrations -seq <name>`. Both `up` and `down` required. Re-run `make migrate-up`.
- **Add seed data** — drop a record into the relevant `testdata/*.json` file, re-run `make seed`.
- **Mock a failure** — flip `serviceable: false` on an address, or add a plan with `priceCents: -1` to make `POST /v1/orders` reject it.

---

## Trade-offs we made (and would revisit)

| Decision                                 | Why                                            | Revisit when                                  |
|------------------------------------------|------------------------------------------------|-----------------------------------------------|
| Single-node Kafka + Postgres in compose  | Dev only, no servers needed.                   | When sharing with QA — switch to managed.     |
| JSON event payloads                      | Zero schema infra; easy to inspect with `kcat`.| Move to Avro + registry once consumers grow.  |
| Same binary publishes + consumes         | One process to run.                            | Split `cmd/api` and `cmd/worker` when scaling.|
| Handwritten SQL                          | Predictable, debuggable.                       | Stay there — ORMs not worth it for this size. |
| `golang-migrate`                          | Plain SQL, well known.                         | Stay.                                         |

---

## Where to look

- App entrypoints → `cmd/api/main.go`, `cmd/worker/main.go`
- Frontend pairing → sibling `AGENTS.md`
- Schema → `migrations/`
- Seed data → `testdata/`
- Local infra → `deploy/docker-compose.yml`
- Smoke tests → `go test ./... -run Smoke`

That's it. Boring on purpose.
