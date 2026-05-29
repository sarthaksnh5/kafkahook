# KafkaHook

KafkaHook is a self-hosted, language-agnostic webhook delivery engine. Your application publishes a JSON message to Kafka describing an HTTP request; KafkaHook consumes it, delivers the webhook, logs the outcome, and retries on failure.

---

## How it works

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

1. Producer publishes a webhook instruction to Kafka.
2. Engine routes immediate or scheduled delivery (Redis delay queue).
3. HTTP worker delivers the request and records the result in Postgres.
4. Dashboard exposes logs, topics, scheduled messages, and stats via REST API.

---

## Quick start

**Recommended — run everything with Docker:**

```bash
cd infra
make setup
docker compose up --build -d
```

| Service    | URL                   |
|------------|-----------------------|
| Engine API | http://localhost:8080 |
| Dashboard  | http://localhost:3000 |

Full Docker hosting steps (config files, verify, topics, troubleshooting): **[SETUP.md §1](./SETUP.md#1-hosting-with-docker-recommended)**.

**Running engine or dashboard from source on your own machine?**  
Follow **[SETUP.md §2 — Native development](./SETUP.md#2-native-development-hosting-for-code-changes)** for infra-in-Docker + host-based engine/dashboard setup.

Webhook message format, publishing, and verifying delivery: **[SETUP.md](./SETUP.md)**.

---

## Documentation

| Guide | Description |
|-------|-------------|
| [SETUP.md](./SETUP.md) | Hosting (Docker + native dev), message schema, publish and verify webhooks |
| [docs/deployment.md](./docs/deployment.md) | Docker images, `engine.env`, production deployment |
| [docs/consumer-guide.md](./docs/consumer-guide.md) | Integration patterns for application developers |
| [docs/topic-settings.md](./docs/topic-settings.md) | Partitions, replication, retry policies |
| [docs/architecture.md](./docs/architecture.md) | Internal design and data flow |
| [docs/contributing.md](./docs/contributing.md) | Development setup and contribution guidelines |

---

## Project layout

```
kafkahook/
├── engine/       Go consumer, HTTP delivery, REST API
├── dashboard/    React + Vite monitoring UI
├── infra/        Docker Compose and environment templates
└── docs/         Full documentation
```

---

## License

MIT
