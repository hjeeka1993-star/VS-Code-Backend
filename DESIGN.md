# DESIGN — Order Intake Backend (Go + Kafka + Postgres)

> Blueprint only. No application code is written yet. This document explains
> **what** we are building and **why**, in plain English, before any coding.
> It is derived from `AGENTS-backend-go.md`.

---

## 1. The big picture (one sentence)

We are building the **"brain" behind a phone-order screen**. When a call-center
agent fills in a customer's address, plan, and install time, this backend checks
everything, saves the order, and tells other systems that an order was placed.

Everything runs **locally on your laptop** — no cloud servers.

---

## 2. Architecture diagram

```
   ┌─────────────────────────────────────────────────────────────┐
   │  YOUR LAPTOP (everything runs locally — no cloud)            │
   │                                                               │
   │   Browser (the frontend, not ours)                           │
   │   http://localhost:5173                                      │
   │            │                                                  │
   │            │  HTTP / JSON  (e.g. "create this order")        │
   │            ▼                                                  │
   │   ┌──────────────────┐         ┌──────────────────┐          │
   │   │  API server      │ writes  │   PostgreSQL     │          │
   │   │  (Go program)    │────────▶│   (database)     │          │
   │   │  port :8000      │ reads   │   port :5432     │          │
   │   └────────┬─────────┘         └──────────────────┘          │
   │            │ "order.created"                                 │
   │            │ (an event / message)                            │
   │            ▼                                                  │
   │   ┌──────────────────┐                                       │
   │   │  Kafka           │  a message queue / "event bus"        │
   │   │  port :9092      │                                       │
   │   └────────┬─────────┘                                       │
   │            │ delivers the message                            │
   │            ▼                                                  │
   │   ┌──────────────────┐         creates a "work order"        │
   │   │  Worker          │────────▶ back into PostgreSQL          │
   │   │  (Go program)    │                                       │
   │   └──────────────────┘                                       │
   └─────────────────────────────────────────────────────────────┘
```

---

## 3. The five moving parts

| Part           | What it is      | Plain English                                                                 |
|----------------|-----------------|-------------------------------------------------------------------------------|
| **API server** | A Go program    | Answers the frontend's requests right away (check address, list plans, create order). |
| **Worker**     | A Go program    | Listens for events in the background and does follow-up work (turns an order into a scheduled "work order"). |
| **PostgreSQL** | A database      | The filing cabinet — stores customers, orders, plans, etc.                    |
| **Kafka**      | A message bus   | A "to-do list conveyor belt." The API drops a note ("order created"); the Worker picks it up later. |
| **Docker**     | A runtime       | Runs Postgres + Kafka for you in isolated boxes so you don't install them by hand. |

---

## 4. Why split into "API" + "Worker" + "Kafka"?

The one concept worth understanding up front — there are two kinds of work:

- **Synchronous** — the agent on the phone needs the answer *now*
  (Is the address serviceable? Save this order). → the **API server** does these instantly.
- **Asynchronous** — follow-up work that can happen a moment later and shouldn't
  make the agent wait (creating the scheduling work order, notifying fulfillment).
  → the API drops an **event into Kafka**, and the **Worker** handles it in the background.

This keeps the phone call fast, and means that if follow-up work is slow or fails,
it can be retried without breaking the call.

---

## 5. Example: clicking "Create Order"

```
1. Frontend  ──POST /v1/orders──▶  API server
2. API saves the order in Postgres        →  status = PENDING
3. API publishes "order.created" to Kafka
4. API replies to frontend: { orderId: "S-223089", status: "PENDING" }   ← agent sees this instantly
        ... meanwhile, in the background ...
5. Worker reads "order.created" from Kafka
6. Worker creates a work order, marks order SCHEDULED → HANDED_OFF
```

---

## 6. HTTP endpoints (the API's "menu")

| Method | Path                           | Purpose                                                     |
|--------|--------------------------------|-------------------------------------------------------------|
| GET    | `/v1/health`                   | Liveness check ("are you alive?")                           |
| POST   | `/v1/serviceability/check`     | `{ address }` → can we install service here?                |
| GET    | `/v1/agents/{id}`              | Agent / Tech ID lookup (e.g. `100010` → Prasanna Kadali)    |
| POST   | `/v1/contacts`                 | Save phone / email / preferences / marketing                |
| GET    | `/v1/plans`                    | Catalog (500 Mbps, 1 Gbps, ...)                             |
| POST   | `/v1/slots/search`             | Find available install time slots                           |
| POST   | `/v1/orders`                   | Create order → `{ orderId: "S-223089", status: "PENDING" }` |
| GET    | `/v1/orders/{customerId}`      | Product orders for a customer                               |
| GET    | `/v1/work-orders/{customerId}` | Skedulo-style work orders                                   |

---

## 7. Kafka topics (the "conveyor belts")

| Topic              | Produced by | Consumed by               | Carries                          |
|--------------------|-------------|---------------------------|----------------------------------|
| `order.created`    | API         | Worker (writes work order)| `{ orderId, customerId, planId }`|
| `order.scheduled`  | Worker      | (future: notifications)   | `{ orderId, slotId, scheduledAt }`|
| `order.handed_off` | Worker      | (future: fulfillment)     | `{ orderId, workOrderId }`        |

---

## 8. Database tables (the "filing cabinet drawers")

- **customers** — name, email, phone
- **addresses** — line, market, serviceable?, type
- **plans** — plan id, name, price
- **agents** — agent id, name
- **orders** — the order itself, with a status: `PENDING → VALIDATED → SCHEDULED → HANDED_OFF`
- **work_orders** — the scheduling/install job created from an order

Order IDs look like `S-223089` to match what the UI shows.

---

## 9. Planned folder layout (created LATER, during build — not yet)

```
order-intake-backend/
├── cmd/
│   ├── api/main.go            # HTTP server entrypoint
│   └── worker/main.go         # Kafka consumer entrypoint
├── internal/
│   ├── http/                  # request handlers
│   ├── domain/                # pure business types + state machine
│   ├── store/                 # Postgres repositories
│   ├── events/                # Kafka producer + consumer
│   ├── config/                # configuration
│   └── seed/                  # loads sample data
├── migrations/                # SQL table definitions
├── deploy/                    # docker-compose.yml + Dockerfile
├── testdata/                  # JSON sample data
├── Makefile
└── go.mod
```

---

## 10. Software we must install first (and why)

| # | Software            | Why we need it                                           | How we'll install |
|---|---------------------|----------------------------------------------------------|-------------------|
| 1 | **Go 1.22+**        | The language the API + Worker are written in.            | `winget`          |
| 2 | **Container engine**| Runs Postgres + Kafka via `docker compose`.              | `winget`          |
| 3 | **golang-migrate**  | Applies the database table definitions (SQL migrations). | `go install`      |
| 4 | **git**             | Version control.                                         | already installed |

> We are **skipping `make`** on purpose. It is only a shortcut for typing commands.
> While learning, running the real commands (`go run ./cmd/api`) is clearer than
> hiding them behind `make api`. It can be added later.

---

## 11. Build order (what happens AFTER tools are installed)

1. Create the folder layout + `go.mod`.
2. Write `docker-compose.yml`, start Postgres + Kafka.
3. Write SQL migrations, apply them.
4. Build the API server (one endpoint at a time, starting with `/v1/health`).
5. Add Kafka publishing + the Worker.
6. Seed sample data, run the full flow end-to-end.

> Status: **we are at step 0** — installing tools. No application code exists yet.
