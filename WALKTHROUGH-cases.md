# WALKTHROUGH — Cases, Queues, SLA & Communications (addition to v1)

> Supplement to [WALKTHROUGH.md](WALKTHROUGH.md). Read that first.
> Design lives in [DESIGN-cases.md](DESIGN-cases.md).

This documents the feature added on top of the v1 backend so that:
1. Every new order auto-creates a **case** of type `OrderFollowUp`.
2. The case is assigned to a **queue** (`default` for now).
3. If the case isn't closed within **24 hours** (configurable), the system
   sends **SMS + email** and records each message in a communication history.

---

## 1. What's new in the repo

```
NEW files:
internal/domain/case.go        Case, Queue, Communication types + case state machine
internal/cases/routing.go      RouteByMarket(...) — returns the queue id for a case
internal/notify/notifier.go    The Notifier interface
internal/notify/log.go         LogNotifier (writes to slog, never calls any provider)
internal/store/cases.go        SQL for cases (CRUD, ListEscalatableCases, ...)
internal/store/queues.go       SQL for queues
internal/store/comms.go        SQL for communications
internal/http/cases.go         All /v1/cases and /v1/queues handlers
migrations/0002_cases.up.sql   creates queues, cases, communications + 3 indexes
migrations/0002_cases.down.sql
testdata/queues.json           seeds the `default` queue

EDITED (additions only):
internal/events/topics.go      adds case.created / case.sla_breached / case.closed + payload structs
internal/http/server.go        wires the 7 new routes
internal/config/config.go      adds CASE_SLA_SECONDS + SLA_SCAN_INTERVAL_SECONDS
internal/seed/seed.go          loads testdata/queues.json
cmd/worker/main.go             creates the case on order.created + runs the SLA ticker
```

---

## 2. Data flow (the diagram, smaller)

```
   POST /v1/orders ──► saves order ──► publishes order.created on Kafka
                                                │
                                                ▼
   ┌───────────────────────── WORKER ──────────────────────────────┐
   │                                                               │
   │   ON order.created                  SLA TICKER (goroutine)    │
   │   - create CASE-XXXXXX              - every SLA_SCAN seconds  │
   │   - route to queue (default)        - find cases past         │
   │   - publish case.created              sla_due_at, not yet     │
   │   - create work order + handoff       escalated               │
   │                                     - SendSMS + SendEmail     │
   │                                     - insert communications   │
   │                                     - set escalated_at        │
   │                                     - publish case.sla_breached│
   └───────────────────────────────────────────────────────────────┘
```

---

## 3. The new endpoints

| Method | Path | What it does |
|--------|------|--------------|
| GET    | `/v1/queues` | list queues |
| GET    | `/v1/queues/{id}/cases` | open cases in a queue |
| GET    | `/v1/cases` | list cases — query params: `status`, `queueId`, `orderId` |
| GET    | `/v1/cases/{id}` | one case, **with embedded communications** |
| GET    | `/v1/cases/{id}/communications` | history only |
| POST   | `/v1/cases/{id}/close` | close (publishes `case.closed`) |
| POST   | `/v1/cases/{id}/assign` | move a case to a different queue, body `{"queueId":"..."}` |

---

## 4. The SLA mechanism — how it actually works

Two env vars control it:

| Env var | Default | Meaning |
|--------|---------|---------|
| `CASE_SLA_SECONDS`         | `86400` (24h) | how long each new case has before it's escalated |
| `SLA_SCAN_INTERVAL_SECONDS`| `60`          | how often the ticker scans for breaches |

The worker runs **two things in parallel** as goroutines:
1. The existing Kafka consumer loop (`reader.ReadMessage`).
2. The new SLA ticker (`runSLATicker`), which every `SLA_SCAN_INTERVAL_SECONDS`:
   - runs `ListEscalatableCases` — a single SQL query: cases where
     `status NOT IN ('CLOSED','CANCELLED')` AND `escalated_at IS NULL` AND
     `sla_due_at < now()`,
   - calls `Notifier.SendSMS` + `Notifier.SendEmail` for each (whichever channels
     the customer has),
   - inserts one row per message into `communications`,
   - stamps the case's `escalated_at` so it's not re-fired next tick,
   - publishes `case.sla_breached` on Kafka.

> The case **status doesn't change** at escalation. Escalation is a side effect.
> The case stays OPEN until an agent closes it via `POST /v1/cases/{id}/close`.

---

## 5. The notification layer (mock today, real later)

`internal/notify` defines a tiny interface:

```go
type Notifier interface {
    SendEmail(ctx, to, subject, body string) (messageID string, err error)
    SendSMS  (ctx, to, body string)         (messageID string, err error)
}
```

The default implementation is `LogNotifier` — it just logs the would-be message
and returns success. **No external service is contacted; no money is spent.**
The `communications` table is the source of truth for "what was sent".

To plug in real providers later, write a `SendGridNotifier` (email) or
`TwilioNotifier` (SMS) in this package; nothing else needs to change.

---

## 6. How to demo it yourself (so you see the escalation fire)

In two terminals, with shorter SLA so you don't wait 24 hours:

```powershell
# Terminal 1 — worker with a 30-second SLA, scan every 5 seconds
$env:CASE_SLA_SECONDS = "30"
$env:SLA_SCAN_INTERVAL_SECONDS = "5"
go run ./cmd/worker
```

```powershell
# Terminal 2 — API server (separate window)
go run ./cmd/api
```

Then place an order via the same flow as before (contact → order). After ~30
seconds the worker's terminal will print three log lines:

```
SLA ticker: cases past SLA  count=1
notify SMS   to=...
notify EMAIL to=...
case SLA breached and escalated  channels=SMS+EMAIL
```

Then verify:

```powershell
# all cases, newest first
Invoke-RestMethod http://localhost:8000/v1/cases | ConvertTo-Json -Depth 6

# one case with its communication history embedded
Invoke-RestMethod http://localhost:8000/v1/cases/CASE-XXXXXX | ConvertTo-Json -Depth 6

# the queue view (what an ops agent sees)
Invoke-RestMethod http://localhost:8000/v1/queues/default/cases | ConvertTo-Json -Depth 6

# close it (agent finished follow-up)
Invoke-RestMethod http://localhost:8000/v1/cases/CASE-XXXXXX/close -Method Post
```

Reset to production defaults by closing the terminal or:
```powershell
Remove-Item Env:CASE_SLA_SECONDS, Env:SLA_SCAN_INTERVAL_SECONDS -ErrorAction SilentlyContinue
```

---

## 7. How to check the DB directly

```powershell
# All cases:
docker exec oib-postgres psql -U orders -d orders -c "select id, order_id, queue_id, status, sla_due_at, escalated_at from cases;"

# Communications:
docker exec oib-postgres psql -U orders -d orders -c "select case_id, channel, recipient, status from communications;"

# Queues:
docker exec oib-postgres psql -U orders -d orders -c "select * from queues;"
```

---

## 8. Two gotchas we hit during the build (and the fixes)

1. **Kafka topic auto-create races on first publish.** kafka-go can fail with
   `Unknown Topic Or Partition` the very first time a brand-new topic is
   written to, even with auto-create enabled on the broker. Fix: pre-create the
   3 topics once at startup:
   ```
   docker exec oib-kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server localhost:9092 --create --if-not-exists \
     --topic case.created --partitions 1 --replication-factor 1
   ```
   (repeat for `case.sla_breached`, `case.closed`).

2. **kafka-go consumer group cold start can take 15–20 seconds.** The very
   first time a worker starts, the consumer group join + initial fetch is
   slow. So an order POSTed immediately after the worker starts may not be
   visible as a case for ~20s. Solution in the demo script: **poll** for the
   case to appear instead of checking once at a fixed offset.

---

## 9. What's still intentionally out of scope

- Real email/SMS providers (SendGrid, Twilio) — just an interface today.
- Per-agent case assignment (queues only).
- Per-market queue routing — the function is wired in (`RouteByMarket`),
  it just returns `"default"` for now.
- Idempotency-key TTL cleanup cron (from v1).
- Reopening a closed case.
