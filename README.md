# KafkaHook

KafkaHook is a self-hosted, language-agnostic webhook delivery engine. Any backend produces a Kafka message describing an HTTP webhook; KafkaHook consumes it and delivers the request exactly as instructed — no business logic, no opinions, just reliable delivery.

---

## Architecture

```
┌─────────────┐     ┌──────────────┐     ┌─────────────┐     ┌──────────────┐
│   Producer  │────▶│    Kafka     │────▶│   Engine    │────▶│  Target URL  │
│ (any stack) │     │    Topic     │     │  (Go)       │     │  (webhook)   │
└─────────────┘     └──────────────┘     └──────┬──────┘     └──────────────┘
                                                │
                    ┌───────────────────────────┼───────────────────────────┐
                    │                           │                           │
                    ▼                           ▼                           ▼
             ┌────────────┐              ┌────────────┐              ┌────────────┐
             │  Postgres  │              │   Redis    │              │ Dashboard  │
             │  (logs)    │              │ (schedule) │              │  (React)   │
             └────────────┘              └────────────┘              └────────────┘
```

**Flow:**
1. Producer publishes a JSON webhook instruction to Kafka.
2. Engine consumer reads the message and routes it to immediate delivery or Redis delay queue.
3. Delivery worker fires the HTTP request, logs the result to Postgres, and retries on failure.
4. Dashboard reads logs, scheduled messages, topic config, and stats via the REST API.

---

## Kafka Message Schema

Every message body must be JSON with this shape:

| Field          | Type              | Required | Description                                      |
|----------------|-------------------|----------|--------------------------------------------------|
| `url`          | string            | yes      | Target webhook URL                               |
| `method`       | string            | yes      | HTTP method (GET, POST, PUT, PATCH, DELETE)      |
| `headers`      | object            | no       | Headers forwarded as-is to the HTTP request      |
| `payload`      | object            | no       | JSON body sent to the target                     |
| `fields`       | string[]          | no       | If set, filter `payload` to these top-level keys |
| `scheduled_at` | ISO 8601 datetime | no       | If future, delay delivery until this time        |

**Example:**

```json
{
  "url": "https://api.example.com/webhooks/order-created",
  "method": "POST",
  "headers": {
    "X-Webhook-Secret": "supersecret",
    "Content-Type": "application/json"
  },
  "payload": {
    "id": "ord_123",
    "name": "Widget",
    "status": "created",
    "amount": 4999
  },
  "fields": ["id", "name", "status"],
  "scheduled_at": "2025-06-01T15:00:00Z"
}
```

With `fields` set, only `{ "id": "ord_123", "name": "Widget", "status": "created" }` is sent as the body.

---

## Run Locally

### Prerequisites

- Docker and Docker Compose

### Start the stack

```bash
cd infra
docker compose up --build
```

Services:

| Service   | URL                        |
|-----------|----------------------------|
| Engine API| http://localhost:8080      |
| Dashboard | http://localhost:3000      |
| Kafka     | localhost:9092             |
| Postgres  | localhost:5432             |
| Redis     | localhost:6379             |

Health check:

```bash
curl http://localhost:8080/health
```

---

## Produce a Test Message

With the stack running, publish a test webhook message to the `webhooks` topic:

```bash
docker exec -it kafkahook-kafka kafka-console-producer \
  --broker-list localhost:9092 \
  --topic webhooks
```

Paste this JSON and press Enter:

```json
{"url":"https://httpbin.org/post","method":"POST","headers":{"X-Test":"kafkahook"},"payload":{"event":"test","message":"hello from kafkahook"}}
```

Check delivery logs:

```bash
curl http://localhost:8080/api/v1/logs
```

---

## Docker Hub

### Publish images

```bash
cd infra
cp .env.example .env
# Edit .env: set DOCKERHUB_USER to your Docker Hub username

docker login
make build    # builds youruser/kafkahook-engine:latest and youruser/kafkahook-dashboard:latest
make push     # uploads both images to Docker Hub
```

Optional: set `IMAGE_TAG=1.0.0` in `infra/.env` for versioned releases.

### Pull and run

```bash
docker pull your-dockerhub-username/kafkahook-engine:latest
docker pull your-dockerhub-username/kafkahook-dashboard:latest
```

Use with `infra/docker-compose.yml` — set `DOCKERHUB_USER` in `infra/.env`, then:

```bash
cd infra
make pull
docker compose up -d --no-build engine dashboard
```

See [docs/deployment.md](./docs/deployment.md) for the full stack.

---

## Project Layout

```
kafkahook/
├── engine/       Go consumer + HTTP delivery + REST API
├── dashboard/    React + Vite monitoring UI
└── infra/        Docker Compose for local development
```

---

## Phase Roadmap

| Phase | Scope |
|-------|-------|
| **Phase 1** | Scaffold: project structure, stubs, migrations, docker-compose |
| **Phase 2** | Kafka consumer, Redis scheduler, HTTP delivery with retries, REST API |
| **Phase 3** | Dashboard UI: logs, topics CRUD, scheduled messages, stats |
| **Phase 4** | Docker images, production compose, nginx proxy |
| **Phase 5** | Observability: structured logging, metrics, alerting hooks |
| **Phase 6** | Production hardening: TLS, auth, rate limiting, deployment guides |

---

## Development

See **[docs/](./docs/)** for full documentation:

- [SETUP.md](./SETUP.md) — quick start: send a webhook, verify delivery
- [docs/architecture.md](./docs/architecture.md) — how it works internally
- [docs/consumer-guide.md](./docs/consumer-guide.md) — integration best practices
- [docs/contributing.md](./docs/contributing.md) — contributing to the codebase
- [docs/deployment.md](./docs/deployment.md) — Docker and production deployment

### Engine

```bash
cd engine
cp .env.example .env
go mod tidy
go run ./cmd/main.go
```

### Dashboard

```bash
cd dashboard
cp .env.example .env
npm install
npm run dev
npm run build
npm test
```

---

## License

MIT
