# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

Order Intake Backend for Omni Fiber's phone-call/order frontend. Go + PostgreSQL + Kafka, all run locally via Docker Compose — no cloud. It serves the synchronous order-intake API (serviceability, contacts, plans, slots, order create) and runs async follow-up work (work-order creation, case management, SLA escalation) off Kafka events.

> Note: `DESIGN.md` says "no application code exists yet" — that is **stale**. The app is fully implemented, including the case-management extension (`DESIGN-cases.md`, `WALKTHROUGH-cases.md`). Treat the design docs as background intent, the code as ground truth.

There is **no Makefile**; `AGENTS-backend-go.md` references `make` targets that don't exist (the project deliberately skips `make`). Run the real commands below.

## Commands

```powershell
# 1. Start Postgres + Kafka (KRaft, no ZooKeeper). Compose file lives in deploy/.
docker compose -f deploy/docker-compose.yml up -d
docker compose -f deploy/docker-compose.yml down -v   # stop + wipe volumes

# 2. Apply migrations (needs golang-migrate CLI; DATABASE_URL has dev defaults)
migrate -path migrations -database "postgres://orders:orders@localhost:5432/orders?sslmode=disable" up
migrate -path migrations -database "postgres://orders:orders@localhost:5432/orders?sslmode=disable" down 1

# 3. Seed sample data from testdata/*.json
go run ./cmd/seed

# 4. Run the two processes (separate terminals)
go run ./cmd/api      # HTTP server on :8000
go run ./cmd/worker   # Kafka consumer + SLA ticker

# Build / vet / test
go build ./...
go vet ./...
go test ./...                            # no *_test.go files exist yet
go test ./internal/domain -run TestName  # single package / single test (once tests are added)
```

API: `http://localhost:8000` · Kafka: `localhost:9092` · Postgres: `localhost:5432` (db/user/pass all `orders`, dev only).

For demos, shorten the SLA (PowerShell, per-process env):
```powershell
$env:CASE_SLA_SECONDS=10; $env:SLA_SCAN_INTERVAL_SECONDS=5; go run ./cmd/worker
```

## Architecture

Two binaries share the same `internal/` packages:

- **`cmd/api`** — HTTP server. Synchronous request path only. Validates against Postgres, writes the order, **then** publishes `order.created` to Kafka.
- **`cmd/worker`** — Kafka consumer **plus** a background SLA ticker goroutine. On `order.created` it (1) auto-creates a follow-up `Case`, (2) creates a mock-Skedulo work order, (3) marches the order `PENDING → SCHEDULED → HANDED_OFF`, publishing an event at each step. The ticker independently scans for cases past SLA and escalates them (SMS + email via `notify`, recorded in `communications`, publishes `case.sla_breached`).

### Package layering (strict, one direction)

```
http → store, events, domain, config      cmd/* → everything
cases → store                              domain → imports nothing internal
```

`domain` is pure business types + the two state machines (`OrderStatus` in `state.go`, `CaseStatus` in `case.go`). It never imports `store`/`http`/`events`. Keep it that way.

### Key flows & invariants

- **All SQL lives in `internal/store/`.** No `pgxpool.Query` outside that package, no ORM — handwritten SQL + `pgx/v5` only. `store.ErrNotFound` is the sentinel handlers map to 4xx.
- **Publish only after the DB commit**, inside the same handler. If publish fails the row already exists, so log + return 5xx and let the client retry idempotently. (`internal/http/orders.go` is the canonical example.)
- **Kafka message key = `customerId`** on every event, so a customer's events stay ordered on one partition. Topics + payload structs are all in `internal/events/topics.go`. Payloads are plain JSON — no schema registry.
- **Idempotency:** `POST /v1/orders` honors an `Idempotency-Key` header, stored in the `idempotency` table; a repeat key returns the original order.
- **Cases are independent of order status** — closing an order does not close its case. A case represents the agent's follow-up obligation. Case routing goes through `cases.RouteByMarket` (currently always returns `"default"`; signature already supports market-based routing).
- **State transitions** are gated by `allowedTransitions` / `allowedCaseTransitions` maps — set status through `Transition`/`CanTransitionTo`, never assign raw.

### Config

`internal/config` (`envconfig`) — every setting has a `default` tag so local dev works with no env. Notable: `PORT`, `DATABASE_URL`, `KAFKA_BROKERS`, `CORS_ORIGINS` (defaults to the Vite dev server), `CASE_SLA_SECONDS`, `SLA_SCAN_INTERVAL_SECONDS`.

## Conventions

- Every `store`/`events` call takes `ctx context.Context` as the first arg.
- Errors are returned, never panicked in request paths; HTTP status mapping is centralized in `internal/http/errors.go`.
- Logs use stdlib `slog` (JSON). Include `order_id`/`customer_id`/`agent_id` when in scope; do **not** log PII (email, full address).
- Response JSON is camelCase even though Go/DB use other casings (see `ordersToResponse`-style converters in handlers).

## Adding things

- **New endpoint** — handler in `internal/http/`, wire the route in `internal/http/server.go` (`Router()`), repo method in `internal/store/`.
- **New event** — constant + payload struct in `internal/events/topics.go`; publish keyed by `customerId`; consume in `cmd/worker/main.go`.
- **New migration** — `migrate create -ext sql -dir migrations -seq <name>`; write both `up` and `down`; re-run the migrate-up command above.
- **New seed data** — edit the relevant `testdata/*.json`, re-run `go run ./cmd/seed`.

## Out of scope (do not build)

Payment and Wrap-up flows. No Confluent/Schema Registry, no ORM. Don't change response shapes without coordinating with the paired frontend `AGENTS.md`.
