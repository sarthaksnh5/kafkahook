# KafkaHook — Setup & Webhook Guide

This guide covers **how to host KafkaHook** and **how to send and verify webhooks** once it is running.

KafkaHook does not accept webhook instructions over HTTP. Your application publishes a JSON message to **Kafka**; the engine consumes it, delivers the HTTP request, and records the outcome.

For production hardening, scaling, and Docker Hub publishing, see [docs/deployment.md](./docs/deployment.md).

---

## Project structure

```
kafkahook/
├── engine/                    # Go backend (Kafka consumer, HTTP delivery, REST API)
│   ├── cmd/main.go            # Entry point
│   ├── config/                # Env loading
│   ├── migrations/            # Postgres schema
│   ├── Dockerfile             # Engine image
│   └── .env.example           # Config when running engine on the host
│
├── dashboard/                 # React + Vite UI (logs, topics, scheduled, stats)
│   ├── Dockerfile             # Dashboard image (nginx)
│   └── .env.example           # Config when running dashboard on the host
│
└── infra/                     # Docker Compose and deployment config
    ├── docker-compose.yml     # Full stack — recommended for hosting
    ├── docker-compose.dev.yml # Infra only (Kafka, Redis) for native dev
    ├── .env.example           # Docker Hub username, dashboard build args
    ├── engine.env.example     # Engine runtime: Kafka, Postgres, Redis
    └── Makefile               # setup, build, push, up, down
```

| Component | Role | Runs in Docker (recommended) | Runs on host (dev) |
|-----------|------|------------------------------|---------------------|
| **Engine** | Consumes Kafka, delivers webhooks, REST API | `kafkahook-engine` container | `cd engine && make run` |
| **Dashboard** | Monitoring and topic configuration | `kafkahook-dashboard` on port 3000 | `cd dashboard && npm run dev` on port 5173 |
| **Kafka** | Message ingress from your apps | `kafkahook-kafka` on port 9092 | `docker-compose.dev.yml` |
| **Postgres** | Delivery logs and topic config | `kafkahook-postgres` on port 5432 | Your own Postgres instance |
| **Redis** | Scheduled and retry delay queue | `kafkahook-redis` on port 6379 | `docker-compose.dev.yml` |

### Configuration files

| File | Used when |
|------|-----------|
| `infra/.env` | Docker image name/tag, dashboard build-time vars (`VITE_API_BASE_URL`, `VITE_DISPLAY_TIMEZONE`) |
| `infra/engine.env` | Engine runtime in Docker (`KAFKA_BROKERS`, `POSTGRES_DSN`, `REDIS_ADDR`, …) |
| `engine/.env` | Engine running natively on the host |
| `dashboard/.env` | Dashboard running natively on the host |

Engine settings are **not baked into the Docker image**. Pass them at container start via `infra/engine.env`.

---

## 1. Hosting with Docker (recommended)

Runs the full stack — Kafka, Postgres, Redis, engine, and dashboard — in containers.

Pre-built images are published on Docker Hub:

- `helikan/kafkahook-engine:latest`
- `helikan/kafkahook-dashboard:latest`

### Prerequisites

- Docker and Docker Compose

### Steps (pull — no build required)

```bash
cd infra
make setup
make up
```

`make setup` creates `infra/.env` and `infra/engine.env` from examples. Defaults use the published `helikan` images and Compose service names for Kafka, Postgres, and Redis.

Edit only if needed:

- **`infra/engine.env`** — change `KAFKA_BROKERS`, `POSTGRES_DSN`, `REDIS_ADDR` when using external services
- **`infra/.env`** — change `VITE_DISPLAY_TIMEZONE` or `IMAGE_TAG` if not using `latest`

### Services

| Service | URL | Container name |
|---------|-----|----------------|
| Engine API | http://localhost:8080 | `kafkahook-engine` |
| Dashboard | http://localhost:3000 | `kafkahook-dashboard` |
| Kafka | localhost:9092 | `kafkahook-kafka` |
| Postgres | localhost:5432 | `kafkahook-postgres` |
| Redis | localhost:6379 | `kafkahook-redis` |

### Verify

```bash
curl http://localhost:8080/health
# {"status":"ok"}

docker compose ps
```

### Useful commands

```bash
cd infra
docker compose logs -f engine      # engine logs
docker compose down               # stop stack
make logs                         # follow engine + dashboard logs
```

### Create a topic

Open the dashboard **Topics** page at http://localhost:3000, or use the API. See [docs/topic-settings.md](./docs/topic-settings.md) for partition and retry settings.

### Build from source (maintainers / contributors only)

Only needed when changing engine or dashboard code:

```bash
cd infra
make setup
make up-build
```

To publish a new version to Docker Hub, see [docs/deployment.md](./docs/deployment.md#publishing-to-docker-hub).

---

## 2. Native development (hosting for code changes)

Use this when you are actively changing engine or dashboard source. Infrastructure runs in Docker; engine and dashboard run on the host with hot reload.

### Prerequisites

- Docker and Docker Compose
- Go 1.22+
- Node.js 20+

### Steps

**1. Start infrastructure**

```bash
cd infra
docker compose -f docker-compose.dev.yml up -d
```

This starts Kafka (`localhost:9092`) and Redis (`localhost:6379`). Postgres is commented out in the dev compose file — use your own local Postgres instance.

**2. Configure and run the engine**

```bash
cd engine
cp .env.example .env
```

Point `engine/.env` at host addresses:

```env
KAFKA_BROKERS=localhost:9092
POSTGRES_DSN=postgres://user:pass@localhost:5432/kafkahook?sslmode=disable
REDIS_ADDR=localhost:6379
```

```bash
make run
```

**3. Configure and run the dashboard (optional)**

```bash
cd dashboard
cp .env.example .env
```

```env
VITE_API_BASE_URL=http://localhost:8080
VITE_DISPLAY_TIMEZONE=Asia/Kolkata
```

```bash
npm install
npm run dev
```

Dashboard: http://localhost:5173

### Verify

```bash
curl http://localhost:8080/health
```

> **Restart the engine** after pulling code changes (`Ctrl+C` then `make run`). `go run` does not hot-reload.

### Stop

```bash
# Ctrl+C engine and dashboard
cd infra
docker compose -f docker-compose.dev.yml down
```

---

## Sending webhooks

Once KafkaHook is running and at least one topic is registered, publish messages to that Kafka topic.

### Message schema

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `url` | string | yes | Target webhook URL |
| `method` | string | yes | HTTP method: `GET`, `POST`, `PUT`, `PATCH`, `DELETE` |
| `headers` | object | no | Request headers sent as-is to the target |
| `payload` | object | no | JSON body sent to the target |
| `fields` | string[] | no | If set, only these top-level `payload` keys are sent |
| `scheduled_at` | ISO 8601 datetime (UTC) | no | If in the future, delivery is delayed until this time. Use UTC with a `Z` suffix, e.g. `2026-05-29T11:38:00Z`. |

### Example — immediate delivery

```json
{
  "url": "https://httpbin.org/post",
  "method": "POST",
  "headers": {
    "X-Webhook-Secret": "my-secret",
    "Content-Type": "application/json"
  },
  "payload": {
    "event": "order.created",
    "order_id": "ord_123",
    "amount": 4999
  }
}
```

### Example — scheduled delivery

```json
{
  "url": "https://httpbin.org/post",
  "method": "POST",
  "payload": { "event": "reminder" },
  "scheduled_at": "2026-06-01T15:00:00Z"
}
```

---

## Publishing messages

### Kafka console (quickest test)

**Docker full stack:**

```bash
docker exec -it kafkahook-kafka kafka-console-producer \
  --broker-list localhost:9092 \
  --topic webhooks
```

**Native dev (infra only):**

```bash
docker exec -it kafkahook-dev-kafka kafka-console-producer \
  --broker-list localhost:9092 \
  --topic webhooks
```

Paste a single-line JSON and press Enter:

```json
{"url":"https://httpbin.org/post","method":"POST","headers":{"X-Test":"kafkahook"},"payload":{"event":"test","message":"hello"}}
```

### From your application

Publish the JSON string as the Kafka message **value** to your registered topic (e.g. `webhooks`). Broker address: `localhost:9092` from the host.

**Node.js (kafkajs)**

```js
import { Kafka } from 'kafkajs'

const kafka = new Kafka({ brokers: ['localhost:9092'] })
const producer = kafka.producer()
await producer.connect()

await producer.send({
  topic: 'webhooks',
  messages: [{
    value: JSON.stringify({
      url: 'https://httpbin.org/post',
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      payload: { event: 'test', source: 'my-app' },
    }),
  }],
})

await producer.disconnect()
```

**Python (confluent-kafka)**

```python
from confluent_kafka import Producer
import json

p = Producer({'bootstrap.servers': 'localhost:9092'})

message = {
    "url": "https://httpbin.org/post",
    "method": "POST",
    "headers": {"Content-Type": "application/json"},
    "payload": {"event": "test", "source": "my-app"},
}

p.produce('webhooks', json.dumps(message).encode('utf-8'))
p.flush()
```

More language examples and production patterns: [docs/consumer-guide.md](./docs/consumer-guide.md).

---

## Checking delivery

### Delivery status values

| Status | Meaning |
|--------|---------|
| `success` | Target URL returned a 2xx response |
| `failed` | Delivery failed; may be retried if topic retry policy allows |
| `retrying` | A retry is queued |
| `dead` | All retry attempts exhausted |
| `scheduled` | Waiting for `scheduled_at` |

### Dashboard

| Hosting mode | Dashboard URL |
|--------------|---------------|
| Docker | http://localhost:3000 |
| Native dev | http://localhost:5173 |

| Page | What to look for |
|------|------------------|
| **Logs** | New row after delivery. Green `success` = delivered. |
| **Stats** | Counters update (`success_count`, `failed_count`, etc.) |
| **Scheduled** | Future-dated messages until their delivery time |

### REST API

```bash
curl "http://localhost:8080/api/v1/logs?limit=10"
curl "http://localhost:8080/api/v1/logs?status=success"
curl http://localhost:8080/api/v1/stats
curl http://localhost:8080/api/v1/scheduled
```

### End-to-end test

```bash
docker exec -it kafkahook-kafka kafka-console-producer \
  --broker-list localhost:9092 \
  --topic webhooks
```

Paste:

```json
{"url":"https://httpbin.org/post","method":"POST","headers":{"X-Test":"kafkahook"},"payload":{"event":"test","message":"hello"}}
```

```bash
curl -s "http://localhost:8080/api/v1/logs?limit=1" | jq '.data[0] | {status, response_code, url, duration_ms}'
```

Expected:

```json
{
  "status": "success",
  "response_code": 200,
  "url": "https://httpbin.org/post",
  "duration_ms": 350
}
```

---

## Troubleshooting

| Symptom | Likely cause | What to do |
|---------|--------------|------------|
| No log appears | Engine not running or topic not registered | `curl localhost:8080/health`; create or sync topic in dashboard |
| Message ignored | Invalid JSON in Kafka value | Check engine logs; message needs `url` and `method` |
| Status `failed` | Target unreachable or non-2xx | Open log detail — inspect `response_code` and `response_body` |
| Status `scheduled` | `scheduled_at` is in the future | Wait, or cancel via dashboard / `DELETE /api/v1/scheduled/:id` |
| CORS errors in dashboard | Origins not allowed | Set `CORS_ALLOWED_ORIGINS` in `engine.env` or `engine/.env` |
| Duplicate webhooks on restart | `KAFKA_CONSUMER_MODE=standalone` | Use `group` mode in production (default in `engine.env.example`) |

---

## Related docs

| Document | Description |
|----------|-------------|
| [README.md](./README.md) | Project overview |
| [docs/deployment.md](./docs/deployment.md) | Production deployment, Docker Hub, env reference |
| [docs/topic-settings.md](./docs/topic-settings.md) | Partitions, replication, retries |
| [docs/consumer-guide.md](./docs/consumer-guide.md) | Integration best practices |
| [docs/architecture.md](./docs/architecture.md) | Internal design |
| [docs/contributing.md](./docs/contributing.md) | Contributing to the codebase |
