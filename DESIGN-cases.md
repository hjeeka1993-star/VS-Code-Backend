# DESIGN-cases.md — Cases, Queues, SLA & Communications

> Add-on design to the v1 Order Intake Backend ([DESIGN.md](DESIGN.md)).
> **Blueprint only — no code is written yet.**

---

## 1. What is a "case"?

A **case** is an internal *task* that wraps an order with its own lifecycle, owner
queue, and deadline (SLA). It is the unit of work an operations agent picks up,
tracks, and closes.

- **Order** = the customer's purchase  (`S-XXXXXX`).
- **Work order** = the install job for the field tech  (`WO-XXXXXX`).
- **Case** = the *internal* task to follow up on the order  (`CASE-XXXXXX`)  ← new.

A case lives in a **queue** (a bucket of work). If it isn't closed in time
(default 24 hours), the system **escalates** it by sending an **email or SMS** to
the customer and **records the message** in a communication history.

---

## 2. New architecture

```
                         ┌────────────────────────────────┐
                         │           API server           │
   POST /v1/orders ───► creates order, publishes order.created
                         └──────────────┬─────────────────┘
                                        │
                                        ▼
                                   ┌──Kafka──┐
                                        │
   ┌────────────────────────────────────┴──────────────────────────────────┐
   │                       WORKER  (extended in this design)               │
   │                                                                       │
   │   On order.created                  SLA ticker (loops every 1 min)    │
   │   ┌─────────────────────┐           ┌─────────────────────────────┐   │
   │   │ create work order   │           │ find cases where:           │   │
   │   │ create CASE-XXXXXX  │           │   sla_due_at < now AND      │   │
   │   │  - assign to queue  │           │   status NOT IN (CLOSED,    │   │
   │   │  - sla_due_at +24h  │           │   CANCELLED) AND            │   │
   │   │ publish case.created│           │   escalated_at IS NULL      │   │
   │   └─────────────────────┘           │ -> Notifier (Email/SMS)     │   │
   │                                     │ -> insert communications row│   │
   │                                     │ -> set escalated_at = now() │   │
   │                                     │ -> publish case.sla_breached│   │
   │                                     └─────────────────────────────┘   │
   └───────────────────────────────────────────────────────────────────────┘
                                        │
                                        ▼
   ┌────────────────────────────────────────────────────────────────────┐
   │                            PostgreSQL                                │
   │   existing: customers, addresses, plans, agents, orders, work_orders │
   │   NEW:      queues, cases, communications                            │
   └────────────────────────────────────────────────────────────────────┘
```

---

## 3. Data model (new tables)

### `queues`
| col      | type   | notes                                       |
|----------|--------|---------------------------------------------|
| `id`     | text PK| e.g., `default`, `london-install`           |
| `name`   | text   | display name                                |
| `market` | text   | nullable; used by the routing rule          |

Seed: `default` (catch-all), plus one per market (`london-install` for "London").

### `cases`
| col            | type        | notes                                                  |
|----------------|-------------|--------------------------------------------------------|
| `id`           | text PK     | `CASE-XXXXXX`                                          |
| `case_type`    | text        | starts with `OrderFollowUp` (more types possible later)|
| `order_id`     | text FK     | → `orders(id)` (nullable for non-order cases)          |
| `customer_id`  | uuid FK     | → `customers(id)` (nullable)                            |
| `queue_id`     | text FK     | → `queues(id)`; required                               |
| `status`       | text        | `OPEN` \| `IN_PROGRESS` \| `CLOSED` \| `CANCELLED`     |
| `priority`     | text        | `LOW` \| `NORMAL` \| `HIGH` (default `NORMAL`)         |
| `subject`      | text        | short title                                            |
| `description`  | text        | optional                                               |
| `created_at`   | timestamptz | default now                                            |
| `updated_at`   | timestamptz | default now                                            |
| `sla_due_at`   | timestamptz | required (= `created_at + sla_duration`)                |
| `escalated_at` | timestamptz | nullable; set when SLA fires (so we don't re-send)     |
| `closed_at`    | timestamptz | nullable                                               |

Indexes: `(queue_id, status)`, `(sla_due_at)` partial where not closed, `(order_id)`.

### `communications`
| col                   | type        | notes                              |
|-----------------------|-------------|------------------------------------|
| `id`                  | uuid PK     |                                    |
| `case_id`             | text FK     | → `cases(id)`                       |
| `order_id`            | text FK     | → `orders(id)` (convenience copy)   |
| `channel`             | text        | `EMAIL` \| `SMS`                   |
| `direction`           | text        | default `OUTBOUND`                 |
| `recipient`           | text        | email address or phone number       |
| `subject`             | text        | nullable (only meaningful for email)|
| `body`                | text        | message content                     |
| `status`              | text        | `SENT` \| `FAILED` \| `QUEUED`     |
| `provider_message_id` | text        | optional id returned by provider    |
| `created_at`          | timestamptz | default now                         |

Index: `(case_id)`.

---

## 4. Lifecycles

### Case state machine

```
        ┌──────────────────────────────────────────┐
        ▼                                          │
   ┌────────┐   pickup    ┌──────────────┐  close  │
   │  OPEN  │────────────▶│ IN_PROGRESS  │─────────┤
   └───┬────┘             └──────┬───────┘         │
       │   close                 │ cancel          ▼
       ├──────────────────────┐  │           ┌──────────┐
       │                      ▼  ▼           │  CLOSED  │
       │                  ┌────────────┐     └──────────┘
       │                  │ CANCELLED  │
       └──────────────────┴────────────┘

   The SLA breach is a side effect, not a state. When sla_due_at < now and
   the case is still OPEN/IN_PROGRESS, we set escalated_at (once) and fire a
   notification. The status does NOT change.
```

### Case <-> Order linkage
- New order → worker auto-creates an `OPEN` case (type `OrderFollowUp`).
- The case stays **OPEN** until an agent **closes it manually** via
  `POST /v1/cases/{id}/close`.
- The case is **independent of order.handed_off** — closing the order does not
  close the case, because "case" represents *agent follow-up*, not "is the order
  scheduled?". This is what makes the SLA meaningful: the agent has a 24-hour
  window to follow up, separate from the install scheduling.

---

## 5. Queue routing

A small Go function in `internal/case/routing.go`:

```
routeCase(order) -> queueID:
    if a queue exists where queue.market == order.market -> return it
    else                                                 -> return "default"
```

Easy to extend later (priority queues, round-robin, etc.). Lives in `internal/case/`
so we don't pollute `store` or `http`.

---

## 6. SLA mechanism (the 24-hour timer)

- **Config** (env vars, with dev-friendly defaults):
  | Name                       | Default | Meaning                                       |
  |----------------------------|---------|-----------------------------------------------|
  | `CASE_SLA_SECONDS`         | `86400` | Time-to-resolve. **Set to e.g. `60` for demos.**|
  | `SLA_SCAN_INTERVAL_SECONDS`| `60`    | How often the ticker checks for breaches.     |

- **Where it runs:** as a second goroutine inside the existing `cmd/worker`
  (same process). No new program to start.
- **Logic each tick:**
  ```sql
  select id, case_type, order_id, customer_id, queue_id, sla_due_at
  from cases
  where status not in ('CLOSED','CANCELLED')
    and escalated_at is null
    and sla_due_at < now();
  ```
  For each row:
  1. fetch the customer's contact info,
  2. call `Notifier.SendSMS` / `SendEmail` (see §7),
  3. insert a row into `communications`,
  4. `update cases set escalated_at = now() where id = ?` (so we don't re-fire),
  5. publish `case.sla_breached` to Kafka.

- **Why poll (not Kafka delayed messages)?** Simpler: one Postgres query per
  minute, no new infrastructure. Plenty fast for the volumes a single-node dev
  system handles.

---

## 7. Notifications (the email/SMS layer)

- New package: `internal/notify`.
- Interface:
  ```go
  type Notifier interface {
      SendEmail(ctx, to, subject, body string) (messageID string, err error)
      SendSMS  (ctx, to, body string)         (messageID string, err error)
  }
  ```
- Default implementation: `LogNotifier` — writes the message to the worker's slog
  output and returns success. **No external service is called.** We can plug in
  SendGrid (email) or Twilio (SMS) later by writing two extra files; nothing else
  changes.
- **Whichever channel is used, the `communications` table records the full
  attempt** — that's the "history" requirement.

---

## 8. Kafka topics (additions)

| Topic               | Producer       | Consumer (future)          | Payload                                       |
|---------------------|----------------|-----------------------------|-----------------------------------------------|
| `case.created`      | worker         | -                           | `{ caseId, caseType, orderId, customerId, queueId, slaDueAt }` |
| `case.sla_breached` | worker (timer) | -                           | `{ caseId, orderId, customerId, channel, recipient }` |
| `case.closed`       | API (on close) | -                           | `{ caseId, closedAt }`                        |

Key = `caseId` on all three (per-case ordering).

---

## 9. HTTP endpoints (additions)

| Method | Path                                  | Purpose                                  |
|--------|---------------------------------------|------------------------------------------|
| GET    | `/v1/queues`                           | list queues                              |
| GET    | `/v1/queues/{id}/cases`                | list cases in a queue (status=OPEN by default) |
| GET    | `/v1/cases`                            | list cases (filters: `status`, `queueId`, `orderId`) |
| GET    | `/v1/cases/{id}`                       | one case, with embedded communications   |
| POST   | `/v1/cases/{id}/close`                 | close a case                             |
| POST   | `/v1/cases/{id}/assign`                | move a case to a different queue         |
| GET    | `/v1/cases/{id}/communications`        | history (also embedded in GET /v1/cases/{id}) |

Out of scope for this iteration (easy to add later):
- `POST /v1/cases` ad-hoc creation (cases are auto-created from orders for now).
- Per-agent assignment within a queue.
- Reopening a closed case.

---

## 10. New / changed files (additive — nothing existing is *deleted*)

NEW:
```
internal/
├── domain/case.go              # Case, Queue, Communication types + state machine
├── case/                       # case-specific domain helpers
│   └── routing.go              #   queue routing function
├── notify/                     # email/SMS interface + LogNotifier
│   ├── notifier.go
│   └── log.go
├── store/cases.go              # queries for cases
├── store/queues.go             # queries for queues
├── store/comms.go              # queries for communications
└── http/cases.go               # handlers for the new endpoints

migrations/0002_cases.up.sql    # creates queues, cases, communications
migrations/0002_cases.down.sql
testdata/queues.json            # seed queues
```

EDITED (small additions only):
- `internal/events/topics.go` — add the 3 new topic constants + payload structs.
- `internal/http/server.go` — wire the new routes.
- `internal/seed/seed.go` — also load `queues.json`.
- `internal/config/config.go` — add `CASE_SLA_SECONDS`, `SLA_SCAN_INTERVAL_SECONDS`.
- `cmd/worker/main.go` — on `order.created` also create+route the case; start a
  second goroutine for the SLA ticker.

We will **never** overwrite logic you already have without telling you first.

---

## 11. Build order (when we start coding)

1. Write migration `0002_cases.up.sql` + run `migrate up`.
2. Add `domain/case.go`, `notify/`, `store/{cases,queues,comms}.go`.
3. Add `case/routing.go`.
4. Extend `events/topics.go` + worker: case auto-creation on `order.created`.
5. Add the SLA ticker goroutine in the worker.
6. Add HTTP handlers + wire routes.
7. Seed queues; end-to-end test with `CASE_SLA_SECONDS=60` so we can *see* the
   escalation actually happen.

---

## 12. Open decisions (waiting on you)

These genuinely change the implementation, so I'll ask them before writing code:

1. **Case types** — start with one (`OrderFollowUp`) or seed several
   (`OrderFollowUp`, `InstallScheduling`, `CustomerCallback`)?
2. **Queue routing** — route by market (recommended; we have `London`) or one
   `default` queue for everything?
3. **Escalation channel** — at SLA breach, send SMS only, email only, or both
   (if the customer has both)?
4. **SLA value** — keep `CASE_SLA_SECONDS=86400` (24h) as the default, with the
   option to override for testing? (Recommended.)
