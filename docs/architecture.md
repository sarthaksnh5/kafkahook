# Architecture — How KafkaHook Works

This document explains what KafkaHook does, what happens in the background from the moment a message is published to Kafka until the webhook is delivered (or marked dead), and how the major components interact.

---

## What KafkaHook is

KafkaHook is a **webhook delivery engine**. Your application does not call target URLs directly. Instead, it publishes a JSON instruction to Kafka describing the HTTP request to make. KafkaHook:

1. Consumes the instruction from Kafka
2. Delivers the HTTP request to the target URL
3. Logs every attempt to Postgres
4. Retries failures according to a configurable policy
5. Exposes logs, stats, and configuration via a REST API and dashboard

KafkaHook has **no business logic** about your domain. It is a reliable pipe: Kafka message in → HTTP request out.

---

## High-level architecture

```
┌─────────────────┐
│  Your App       │  publishes JSON webhook instruction
│  (any language) │
└────────┬────────┘
         │
         ▼
┌─────────────────┐     ┌──────────────────────────────────────────────┐
│  Kafka Topic    │────▶│  Engine (single Go process)                  │
│  (e.g. webhooks)│     │                                              │
└─────────────────┘     │  ┌──────────┐   ┌───────────┐   ┌──────────┐ │
                        │  │ Consumer │──▶│ Pipeline  │──▶│ Delivery │─┼──▶ Target URL
                        │  └──────────┘   └─────┬─────┘   └──────────┘ │
                        │                       │                        │
                        │                 ┌─────▼─────┐                  │
                        │                 │ Scheduler │ (Redis)          │
                        │                 └───────────┘                  │
                        │                                              │
                        │  ┌──────────┐                                │
                        │  │ REST API │◀── Dashboard / your tools      │
                        │  └────┬─────┘                                │
                        └───────┼────────────────────────────────────────┘
                                │
                    ┌───────────┴───────────┐
                    ▼                       ▼
             ┌────────────┐           ┌────────────┐
             │  Postgres  │           │   Redis    │
             │ (audit log)│           │ (delay Q)  │
             └────────────┘           └────────────┘
```

### Component roles

| Component | Technology | Role |
|-----------|------------|------|
| **Kafka** | Apache Kafka | Durable ingress queue. Your apps produce here. |
| **Engine** | Go | Consumes Kafka, routes, delivers HTTP, serves API |
| **Postgres** | PostgreSQL | Permanent record of every delivery attempt |
| **Redis** | Redis sorted set | Delay queue for scheduled messages and retries |
| **Dashboard** | React + Vite | UI over the REST API |

---

## The engine process

The engine is a single binary (`engine/cmd/main.go`) that runs **six concurrent goroutines** connected by Go channels:

```
                    ┌─────────────────────────────────────────────────┐
                    │                  main.go                         │
                    │                                                  │
  Kafka ──▶ ConsumerManager ──▶ consumerCh ──▶ pipeline.Run              │
                    │              │                    │              │
                    │              │         ┌─────────┴─────────┐    │
                    │              │         ▼                   ▼    │
                    │              │    sched.Schedule      deliveryCh │
                    │              │         │                   │    │
                    │              │    scheduler.Run            │    │
                    │              │         │                   │    │
                    │              │    scheduledOut ──▶ bridge ──┘    │
                    │              │                         │         │
                    │              │                    Delivery Pool  │
                    │              │                         │         │
                    │              │                         ▼         │
                    │              │                    HTTP + Postgres│
                    │              │                                  │
                    │         REST API (Gin) ◀── Dashboard             │
                    └─────────────────────────────────────────────────┘
```

All internal channels are buffered (capacity 100). Shutdown is coordinated via `context.Context` cancellation on `SIGINT`/`SIGTERM`.

---

## Message flow (step by step)

### Phase 1 — Kafka consumption

**Package:** `engine/internal/consumer` + `engine/internal/topicregistry`

1. `TopicRegistry` loads active topics from Postgres (`topic_configs`) on startup and can auto-import existing Kafka topics.
2. `ConsumerManager` starts one or more Kafka readers per registered topic:
   - **`standalone` mode** (dev): one reader per partition
   - **`group` mode** (prod): one reader per topic using the consumer group
3. Each reader unmarshals the message body as `models.WebhookMessage` (JSON with `url`, `method`, optional `headers`, `payload`, `fields`, `scheduled_at`).
4. Validation: `url` and `method` must be non-empty. Invalid JSON or missing fields → logged, message committed and **skipped** (not retried).
5. A new `message_id` (UUID) is assigned at consume time.
6. A `ConsumerMessage` envelope (including the Kafka topic name) is sent to `consumerCh`.
7. The Kafka offset is **committed** after successful enqueue.

> **Important:** Kafka offset is committed before HTTP delivery completes. Delivery failures are handled by the engine's retry/dead-letter logic in Postgres, not by re-reading from Kafka.

### Phase 2 — Pipeline routing

**Package:** `engine/internal/pipeline`

`pipeline.Run` reads from `consumerCh` and calls `routeMessage`:

| Condition | Action |
|-----------|--------|
| `scheduled_at` is set **and** in the future | Build `scheduler.ScheduledMessage`, call `sched.Schedule()` → Redis |
| Otherwise | Send `delivery.DeliveryMessage` with `AttemptNumber: 1` directly to `deliveryCh` |

There is no Postgres write at this stage for immediate messages. The first log row is created when delivery is attempted.

### Phase 3 — Redis scheduler (delay queue)

**Package:** `engine/internal/scheduler`

Redis key: `kafkahook:scheduled` (sorted set)

**Used for two purposes:**

1. **User-scheduled delivery** — messages with a future `scheduled_at`
2. **Automatic retries** — failed deliveries re-queued with a computed delay

**`Schedule(ctx, msg)`**
- Serialises `ScheduledMessage` to JSON
- `ZADD` with score = `scheduled_at` Unix timestamp

**`Run(ctx)`** (polls every 1 second)
- `ZRANGEBYSCORE` for entries with score ≤ now
- Atomically removes claimed entries via pipeline `ZREM`
- Sends due messages to `scheduledOut` channel
- If `scheduledOut` is full, re-schedules the message

**`List` / `Cancel`**
- Used by the REST API and dashboard to inspect or cancel pending messages

### Phase 4 — Bridge

**Function:** `bridgeScheduledToDelivery` in `main.go`

Maps `scheduler.ScheduledMessage` → `delivery.DeliveryMessage`, preserving `AttemptNumber`, and writes to `deliveryCh`.

Both immediate pipeline output and scheduler output converge on the **same delivery channel**.

### Phase 5 — HTTP delivery

**Package:** `engine/internal/delivery`

A dynamic **delivery worker pool** reads from `deliveryCh`. Pool size is `min(sum(partition_count across active topics), DELIVERY_WORKER_MAX)` (default cap 32). Each worker calls `processMessage` → `Deliver`:

1. **`filterPayload`** — if `fields` is set, only those top-level keys from `payload` are sent
2. Builds HTTP request with **30 second timeout** (not configurable via env today)
3. Sets `Content-Type: application/json` if not provided in headers
4. Executes the request, reads and closes the response body
5. **`InsertDeliveryLog`** — writes a row to Postgres with:
   - Request details (`url`, `method`, `payload_sent`, `headers_sent`)
   - Response details (`response_code`, `response_body`, `duration_ms`)
   - `status`: `success` if 2xx, otherwise `failed`
   - `attempt_number`, `message_id`, `topic`

### Phase 6 — Retry on failure

If `Deliver` returns an error (timeout, connection failure, non-2xx):

1. **`resolveRetryPolicy`** loads `topic_configs` row where `topic_name` matches the message's Kafka topic
   - No config found → `max_retries = 0` (no retries), exponential strategy, 60s base interval
2. If `attempt_number >= max_retries + 1` → **`markDead`** (status = `dead`)
3. Otherwise:
   - Update current log status to `retrying`
   - Compute backoff via `computeBackoff`:
     - `fixed` → `retry_interval_seconds`
     - `exponential` → `retry_interval_seconds × 2^(attempt-1)`
   - Create new `ScheduledMessage` with `AttemptNumber + 1` and future `scheduled_at`
   - Call `scheduler.Schedule` → back into Redis delay queue

Each retry attempt creates a **new** `delivery_logs` row when executed.

---

## Delivery status lifecycle

```
                    ┌─────────────┐
                    │  (no log)   │  scheduled_at in future
                    └──────┬──────┘
                           │ appears in Redis / Scheduled API
                           ▼
              ┌────────────────────────┐
              │  scheduled (in Redis)  │
              └───────────┬────────────┘
                          │ due time reached
                          ▼
              ┌────────────────────────┐
         ┌───▶│  delivery attempted    │
         │    └───────────┬────────────┘
         │                │
         │         ┌──────┴──────┐
         │         ▼             ▼
         │    ┌─────────┐   ┌─────────┐
         │    │ success │   │ failed  │
         │    └─────────┘   └────┬────┘
         │                       │
         │                retries left?
         │                 ┌─────┴─────┐
         │                yes          no
         │                 ▼            ▼
         │           ┌──────────┐  ┌──────┐
         └───────────│ retrying │  │ dead │
                     └──────────┘  └──────┘
```

| Status | Where it lives | Meaning |
|--------|----------------|---------|
| *(pending in Redis)* | Redis sorted set | Not yet delivered; visible via `/api/v1/scheduled` |
| `success` | Postgres `delivery_logs` | Target returned 2xx |
| `failed` | Postgres | Attempt failed; may transition to `retrying` |
| `retrying` | Postgres | Retry scheduled in Redis |
| `dead` | Postgres | All retry attempts exhausted |

---

## Data stores

### Postgres — source of truth for history

**Table: `delivery_logs`**
- One row per HTTP attempt (initial + each retry)
- Indexed by `status`, `topic`, `created_at`

**Table: `topic_configs`**
- Retry policy per Kafka topic name
- `max_retries`, `retry_strategy` (`fixed` | `exponential`), `retry_interval_seconds`

Migrations run automatically on engine startup (`golang-migrate`, `engine/migrations/`).

### Redis — ephemeral scheduling

- Holds messages waiting for a future delivery time
- **Not** a durable audit log — if Redis is wiped, pending scheduled/retry messages are lost
- Postgres retains all completed attempts

---

## REST API (read path)

The API does **not** accept webhook instructions. It is for observability and configuration.

| Endpoint | Purpose |
|----------|---------|
| `GET /health` | Liveness check |
| `GET /api/v1/logs` | Paginated delivery history |
| `GET /api/v1/logs/:id` | Full attempt detail |
| `POST /api/v1/logs/:id/retry` | Marks log as `retrying` (does not re-enqueue delivery today) |
| `GET /api/v1/scheduled` | Pending Redis messages |
| `DELETE /api/v1/scheduled/:id` | Cancel a pending message |
| `GET/POST/PUT/DELETE /api/v1/topics` | Retry policy CRUD |
| `GET /api/v1/stats` | Aggregate counts by status |

---

## Package boundaries (engine)

Each package has a single responsibility. Cross-package rules:

| Package | Responsibility | Must not |
|---------|----------------|----------|
| `consumer` | Kafka read, validate, enqueue | Call delivery or store directly |
| `pipeline` | Route immediate vs scheduled | Contain SQL or HTTP logic |
| `scheduler` | Redis delay queue | Know about Kafka or HTTP |
| `delivery` | HTTP dispatch + retry decisions | Know about Kafka |
| `store` | Parameterised SQL only | Contain business logic |
| `api/handlers` | HTTP translation | Contain business logic |
| `models` | Structs, enums, constants | Contain logic |

Communication between packages uses **channels** (consumer → pipeline → delivery) and **interfaces** (delivery → store, delivery → scheduler).

---

## Dashboard

The dashboard (`dashboard/`) is a React SPA that calls the engine REST API via axios. It does not connect to Kafka, Postgres, or Redis directly.

Features:
- **Logs** — filter, paginate, detail view
- **Scheduled** — list and cancel pending messages
- **Topics** — create Kafka topics, sync from cluster, CRUD retry policies
- **Stats** — live counters

Server state is managed with TanStack Query. The dashboard is optional for operation — the engine runs independently.

---

## Design constraints (current version)

Understanding these helps when extending or operating the system:

1. **Multi-topic per engine** — topics are registered in Postgres and provisioned in Kafka via the Topics API. Partition count and replication factor are set at create time only.
2. **Retry policy keyed to Kafka topic name** — `GetTopicConfigByName(ctx, msg.Topic)`, not per-message.
3. **At-least-once from Kafka** — offset committed before delivery; duplicates possible if engine crashes between commit and delivery.
4. **Manual API retry is status-only** — `POST /logs/:id/retry` does not schedule a new delivery attempt.
5. **No authentication on API** — suitable for internal networks; add auth before public exposure.
6. **HTTP timeout is hardcoded** — 30 seconds in `delivery` package.

---

## Further reading

- [Consumer Developer Guide](./consumer-guide.md) — how to integrate as an application developer
- [Contributing Guide](./contributing.md) — how to extend the engine or dashboard
- [Deployment Guide](./deployment.md) — running in production
