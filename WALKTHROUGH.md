# WALKTHROUGH — Order Intake Backend, explained

This is the "explain me everything" document. It covers **what we built**, **every
file and what its code does**, **the logic/flow**, and **how to run and inspect it
yourself**. Read it top to bottom — it's written for someone new to backend work.

> Status: ✅ Built and verified end-to-end on 2026-05-27. The full order flow runs:
> API → Postgres → Kafka → Worker → Postgres.

---

## 1. The 60-second summary

We built the backend for a phone-order screen. A call-center agent enters an
address, picks a plan, and places an order. This backend:

1. **Answers the agent instantly** (is the address serviceable? what plans exist?
   save this order) — that's the **API server**.
2. **Saves data** in **PostgreSQL** (a database).
3. **Drops an event** ("order.created") onto **Kafka** (a message bus).
4. A separate **Worker** picks up that event in the background and turns the order
   into a scheduled "work order", updating its status as it goes.

Two programs you run (`api` and `worker`), two infrastructure containers
(`postgres` and `kafka`).

---

## 2. The big picture (data flow)

```
Browser/agent
    │  HTTP JSON
    ▼
┌────────────┐  writes/reads   ┌────────────┐
│ API server │◀───────────────▶│ PostgreSQL │
│  :8000     │                 │  :5432     │
└─────┬──────┘                 └─────▲──────┘
      │ publishes "order.created"    │ writes work order,
      ▼                              │ updates status
┌────────────┐   delivers     ┌──────┴─────┐
│   Kafka    │───────────────▶│   Worker   │
│  :9092     │                └────────────┘
└────────────┘
```

**Why two programs instead of one?** The phone call must feel instant. Saving the
order is fast, so the API does it synchronously and replies right away. The
follow-up work (scheduling, handoff) can happen a second later, so we hand it to
the Worker via Kafka. If the follow-up is slow or fails, the call isn't affected,
and the work can be retried.

---

## 3. The folder layout

```
VS Code Backend/
├── cmd/                      # the runnable programs ("main" packages)
│   ├── api/main.go           # the HTTP server
│   ├── worker/main.go        # the Kafka consumer
│   └── seed/main.go          # loads sample data
├── internal/                 # our private library code
│   ├── config/config.go      # reads settings from environment variables
│   ├── domain/               # pure business types + rules (no DB, no web)
│   │   ├── order.go          #   the data types (Order, Customer, Plan, ...)
│   │   └── state.go          #   the order state machine
│   ├── store/                # ALL database queries live here
│   │   ├── store.go          #   connection pool + ErrNotFound
│   │   ├── catalog.go        #   plans, agents, addresses
│   │   ├── customers.go      #   customers
│   │   └── orders.go         #   orders, work orders, idempotency
│   ├── events/               # ALL Kafka code lives here
│   │   ├── topics.go         #   topic names + event payload types
│   │   ├── publisher.go      #   produce (write) messages
│   │   └── consumer.go       #   build a consumer (reader)
│   ├── http/                 # the web layer: router + handlers
│   │   ├── server.go         #   builds the chi router, lists all routes
│   │   ├── errors.go         #   JSON response/error helpers
│   │   ├── health.go         #   GET /v1/health
│   │   ├── serviceability.go #   POST /v1/serviceability/check
│   │   ├── agents.go         #   GET /v1/agents/{id}
│   │   ├── plans.go          #   GET /v1/plans
│   │   ├── contacts.go       #   POST /v1/contacts
│   │   ├── slots.go          #   POST /v1/slots/search
│   │   └── orders.go         #   POST /v1/orders + the two GETs
│   └── seed/seed.go          # reads testdata/*.json -> database
├── migrations/               # SQL that creates the tables
│   ├── 0001_init.up.sql      #   create tables
│   └── 0001_init.down.sql    #   drop tables (to undo)
├── testdata/                 # sample data, loaded by `seed`
│   ├── addresses.json
│   ├── plans.json
│   └── agents.json
├── deploy/
│   ├── docker-compose.yml    # runs Postgres + Kafka
│   └── Dockerfile            # builds a container image (for later deployment)
├── go.mod / go.sum           # project name + library versions
├── DESIGN.md                 # the blueprint
└── WALKTHROUGH.md            # this file
```

### The one layering rule

> `http` may use `store`, `events`, and `domain`.
> `store` and `events` may use `domain`.
> **`domain` uses nothing of ours** — it's pure business types.

This keeps the business rules independent of the database and the web framework,
so either can be swapped without touching the core.

---

## 4. Every file, explained

### 4.1 `internal/config/config.go` — settings

A single `Config` struct. Each field is read from an environment variable, with a
sensible **default** for local development (so you don't have to set anything):

| Setting        | Env var         | Default                                                        |
|----------------|-----------------|----------------------------------------------------------------|
| `Port`         | `PORT`          | `8000`                                                         |
| `DatabaseURL`  | `DATABASE_URL`  | `postgres://orders:orders@localhost:5432/orders?sslmode=disable` |
| `KafkaBrokers` | `KAFKA_BROKERS` | `localhost:9092`                                              |
| `CORSOrigins`  | `CORS_ORIGINS`  | `http://localhost:5173`                                       |

`Load()` fills the struct using the `envconfig` library. This is the "twelve-factor"
idea: configuration comes from the environment, not hard-coded.

### 4.2 `internal/domain/` — the business core

- **`order.go`** defines the plain data types: `Customer`, `Address`, `Plan`,
  `Agent`, `Order`, `WorkOrder`, and the `OrderStatus` constants
  (`PENDING`, `VALIDATED`, `SCHEDULED`, `HANDED_OFF`). These are just structs —
  no database, no JSON behavior, no web. Pure data.
- **`state.go`** is the **state machine**. `allowedTransitions` is a map saying
  "from PENDING you may go to VALIDATED or SCHEDULED; from SCHEDULED you may go to
  HANDED_OFF", etc. `CanTransitionTo` and `Transition` enforce it. This is the
  single place that decides what status changes are legal, so no other code can
  set a nonsensical status.

### 4.3 `internal/store/` — the database layer

The rule (from the spec): **no SQL anywhere except this package.**

- **`store.go`**: `Connect()` opens a **connection pool** (`pgxpool`) — a set of
  reusable database connections — and `Ping`s to confirm the DB is reachable.
  Defines `ErrNotFound`, our own "row doesn't exist" error, and `notFound()` which
  translates pgx's internal `ErrNoRows` into `ErrNotFound`. That way the rest of
  the app never needs to know about pgx internals.
- **`catalog.go`**: queries for plans, agents, and addresses. Reads
  (`ListPlans`, `GetPlan`, `GetAgent`, `FindAddressByLine`) and idempotent inserts
  (`UpsertPlan`, `UpsertAgent`, `UpsertAddress`) used by the seeder. "Upsert" =
  insert, but `on conflict do nothing` so running it twice is harmless.
- **`customers.go`**: `CreateCustomer` and `GetCustomer`. The `nullable()` helper
  turns an empty string into a SQL `NULL`.
- **`orders.go`**: the order queries. Highlights:
  - `CreateOrder` inserts an order; the `fulfillment` map is converted to JSON and
    stored in a `JSONB` column.
  - `scanOrderInto` reads a row into an `Order` (decoding the JSONB back into a
    map). The `rowScanner` interface lets the same helper work for both a single
    row and a loop of many rows.
  - `OrderExists` powers the unique-id retry (see §5).
  - `UpdateOrderStatus` is what the worker calls to advance the lifecycle.
  - `CreateWorkOrder` / `GetWorkOrdersByCustomer` handle work orders.
  - `GetIdempotentOrderID` / `SaveIdempotency` implement safe retries.

Every query takes `ctx context.Context` as its first argument — that lets a slow
query be cancelled if the caller (the HTTP request) goes away.

### 4.4 `internal/events/` — the Kafka layer

- **`topics.go`**: the three topic name constants, plus the **payload structs**
  (`OrderCreated`, `OrderScheduled`, `OrderHandedOff`) with `json:"..."` tags so
  they serialize to clean camelCase JSON.
- **`publisher.go`**: `Publisher` wraps a kafka `Writer`. `Publish` marshals the
  payload to JSON and writes one message, **keyed by `customerId`** — keying by
  customer means all events for one customer land on the same partition and stay
  in order. `Balancer: &kafka.Hash{}` is what routes by key.
- **`consumer.go`**: `NewReader` builds a kafka `Reader` bound to a topic and a
  **consumer group** (`order-worker`). The group lets Kafka remember which
  messages this worker has already handled, so a restart resumes where it left off.

### 4.5 `internal/http/` — the web layer

- **`server.go`**: the `API` struct holds the handlers' dependencies (`store`,
  `pub`, `log`, `cfg`). `Router()` builds the chi router: it installs middleware
  (request id, request logging, panic recovery, CORS) and then lists **every route**
  mapping a method+path to a handler function. This file is the table of contents
  for the whole API.
- **`errors.go`**: `writeJSON` (write any value as JSON + status code) and
  `writeError` (write `{"error":"..."}` + status). Centralizing this keeps every
  response consistent.
- **One file per endpoint group.** Each handler: decodes the request, calls the
  `store`/`events`, maps any error to the right HTTP status, and writes JSON.
  - `health.go` → always `{"status":"ok"}`.
  - `serviceability.go` → looks up the address; unknown address ⇒ `serviceable:false`.
  - `agents.go` → reads `{id}` from the path with `chi.URLParam`; 404 if missing.
  - `plans.go` → lists the catalog.
  - `contacts.go` → generates a customer UUID, saves it, returns `customerId`.
  - `slots.go` → returns **mock** install windows (no slots table; a real system
    would call a scheduler).
  - `orders.go` → the big one (see §5).

### 4.6 `cmd/` — the runnable programs

- **`cmd/api/main.go`**: load config → connect to Postgres → create the Kafka
  publisher → build the API and `ListenAndServe` on the port. `defer st.Close()` /
  `defer pub.Close()` ensure clean shutdown.
- **`cmd/worker/main.go`**: load config → connect to Postgres + Kafka → loop
  forever calling `reader.ReadMessage`. For each message it runs
  `handleOrderCreated` (see §5). `signal.NotifyContext` lets Ctrl+C stop it cleanly.
- **`cmd/seed/main.go`**: thin wrapper that calls `seed.Run` to load the JSON
  sample data.

### 4.7 `migrations/` and `testdata/`

- `0001_init.up.sql` creates all tables (customers, addresses, plans, agents,
  orders, work_orders, idempotency) plus two indexes. `0001_init.down.sql` drops
  them, so a migration can be reversed.
- `testdata/*.json` is the seed data — including the exact demo address from the
  UI recording, so the demo flow always works.

### 4.8 `deploy/`

- `docker-compose.yml` runs **PostgreSQL 16** and **Apache Kafka 3.7** (KRaft mode,
  no ZooKeeper), single node each. Postgres has a health check so we know when it's
  ready.
- `Dockerfile` is a multi-stage build (compile in a Go image, copy the small binary
  into a tiny final image) — for when you deploy this somewhere later. Not needed
  for local dev.

> Note: the spec's compose sketch used a `bitnami/kafka` image. We used the
> **official `apache/kafka`** image instead (it's the same Apache Kafka 3.7 in
> KRaft mode) because it pulls reliably without licensing friction. The env-var
> names differ slightly, which is why our compose file looks a bit different from
> the sketch.

---

## 5. The most important logic: `POST /v1/orders`

This handler (`internal/http/orders.go`) is the heart of the system. Step by step:

1. **Decode** the JSON body (`customerId`, `addressLine`, `planId`, `agentId`,
   `jobType`, `fulfillment`).
2. **Idempotency check.** If the request carries an `Idempotency-Key` header we've
   seen before, return the **same** order id we created last time — no duplicate.
   (We proved this: posting twice with `demo-key-1` returned `S-541361` both times.)
3. **Validate** against the database, returning a clear 4xx if anything is wrong:
   - plan must exist and have a non-negative price (a `priceCents: -1` plan is
     rejected — the spec's deliberate "mock a failure" hook),
   - agent must exist,
   - customer must exist,
   - address must exist **and be serviceable** (else `422 Unprocessable Entity`).
4. **Generate a unique id** `S-XXXXXX`. `newOrderID` makes a random one and checks
   `OrderExists`; on the rare collision it retries (up to 5 times).
5. **Insert the order** with status `PENDING`.
6. **Save the idempotency key** (if provided) so retries are safe.
7. **Publish `order.created` to Kafka — AFTER the insert committed.** This ordering
   matters: the order row must exist before any consumer reads the event. If
   publishing fails, the row already exists, so we log it and return `502` — the
   frontend can retry with the same `Idempotency-Key`, which returns the existing
   order instead of making a new one.
8. **Reply** `201 Created` with `{ orderId, status: "PENDING" }`.

Then, independently, the **Worker** (`cmd/worker/main.go` → `handleOrderCreated`):

1. reads `order.created` from Kafka,
2. creates a **work order** (`WO-XXXXXX`, scheduled two days out),
3. moves the order `PENDING → SCHEDULED`, publishes `order.scheduled`,
4. moves it `SCHEDULED → HANDED_OFF`, publishes `order.handed_off`.

That's why, a moment after creating the order, `GET /v1/orders/{id}` showed
`HANDED_OFF` and `GET /v1/work-orders/{id}` showed `WO-973504`.

---

## 6. How to run it yourself

Open a terminal in this folder. (We skipped `make`, so these are the real commands.)

```powershell
# --- one-time per session: start the database + Kafka ---
docker compose -f deploy/docker-compose.yml up -d

# --- one-time after first start: create tables + load sample data ---
# (migrate lives in %USERPROFILE%\go\bin, which is on your PATH)
migrate -path migrations -database "postgres://orders:orders@localhost:5432/orders?sslmode=disable" up
go run ./cmd/seed

# --- run the app: use TWO terminals ---
# terminal 1:
go run ./cmd/worker
# terminal 2:
go run ./cmd/api
```

Now the API is at http://localhost:8000. Try it in a browser:
http://localhost:8000/v1/health → `{"status":"ok"}`.

**Stop the app:** press `Ctrl+C` in each terminal.
**Stop the infrastructure:** `docker compose -f deploy/docker-compose.yml down`
(add `-v` to also wipe the database volume and start fresh next time).

### Call the API from PowerShell (examples)

```powershell
# list plans
Invoke-RestMethod http://localhost:8000/v1/plans

# check an address
$body = @{ address = "1 SWEATLAND AVE, LONDON OH 43140-1235" } | ConvertTo-Json
Invoke-RestMethod http://localhost:8000/v1/serviceability/check -Method Post -ContentType application/json -Body $body

# save a contact -> returns a customerId
$c = Invoke-RestMethod http://localhost:8000/v1/contacts -Method Post -ContentType application/json -Body (@{name="Jane"; phone="555-0100"} | ConvertTo-Json)

# place an order
$order = @{ customerId=$c.customerId; addressLine="1 SWEATLAND AVE, LONDON OH 43140-1235"; planId="F0032580888OMNI1000MREG2024"; agentId="100010"; jobType="ResDropInstall" } | ConvertTo-Json
Invoke-RestMethod http://localhost:8000/v1/orders -Method Post -ContentType application/json -Body $order
```

---

## 7. How to look inside (inspect the data)

```powershell
# See the rows in Postgres:
docker exec -it oib-postgres psql -U orders -d orders -c "select id, status from orders;"
docker exec -it oib-postgres psql -U orders -d orders -c "select id, order_id, skedulo_status from work_orders;"

# List Kafka topics:
docker exec oib-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Read the messages on a topic (Ctrl+C to stop):
docker exec oib-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order.created --from-beginning
```

---

## 8. A real bug we hit (and the lesson)

During testing, every endpoint except `/v1/health` returned **404**. The cause: an
**orphaned server process from an earlier run was still holding port 8000**, so the
new server couldn't start — and the old one only knew the `/v1/health` route. The
fix was to kill the stale process and restart.

**Lesson:** when you stop a Go server, make sure it actually stopped. If you ever
get "address already in use" or surprising 404s, check who owns the port:

```powershell
Get-NetTCPConnection -LocalPort 8000 -State Listen | ForEach-Object { Get-Process -Id $_.OwningProcess }
# then: Stop-Process -Id <pid> -Force
```

Running with `go run ./cmd/api` in a normal terminal and stopping with `Ctrl+C`
avoids this entirely.

---

## 9. What's intentionally NOT built (per the spec)

- **Payment** and **Wrap up** — out of scope.
- **Schema Registry / Avro** — event payloads are plain JSON for now.
- **Auth** — there's no login; this is a local dev backend.
- **`preferences` / `marketing`** on contacts are accepted by the API but not
  stored (the schema has no columns for them yet).
- **Idempotency-key TTL cleanup** — the spec mentions a 24h cron; the table exists
  but the cleanup job is not built.

---

## 10. Glossary (quick reference)

- **API / endpoint** — a URL the frontend calls (e.g. `POST /v1/orders`).
- **Handler** — the Go function that runs for one endpoint.
- **Router** (`chi`) — maps URL paths to handlers.
- **Middleware** — code that runs on every request (logging, CORS, recovery).
- **Migration** — a SQL script that changes the database structure.
- **Pool** (`pgxpool`) — a set of reusable database connections.
- **Producer / Consumer** — programs that write / read Kafka messages.
- **Topic** — a named stream of Kafka messages (e.g. `order.created`).
- **Consumer group** — lets Kafka track a consumer's progress across restarts.
- **Idempotency** — doing the same request twice has the same effect as once.
- **JSONB** — PostgreSQL's binary JSON column type (used for `fulfillment`).
- **Container** (Docker) — an isolated box running one piece of software.
```
