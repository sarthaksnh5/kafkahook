# KafkaHook

KafkaHook is a self-hosted, language-agnostic webhook delivery engine. Your application publishes a JSON message to Kafka describing an HTTP request; KafkaHook consumes it, delivers the webhook, logs the outcome, and retries on failure.

**Docker images:** [`helikan/kafkahook-engine`](https://hub.docker.com/r/helikan/kafkahook-engine) · [`helikan/kafkahook-dashboard`](https://hub.docker.com/r/helikan/kafkahook-dashboard)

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

## Screenshots

### Stats
![KafkaHook stats dashboard](./images/stats.png)

### Delivery logs
![KafkaHook delivery logs](./images/logs.png)

### Topics
![KafkaHook topic configuration](./images/topics.png)

### Scheduled webhooks
![KafkaHook scheduled messages](./images/scheduled.png)

---

## Quick start

**Recommended — pull pre-built images and run with Docker Compose** (no local build):

```bash
cd infra
make setup
make up
```

| Service    | URL                   |
|------------|-----------------------|
| Engine API | http://localhost:8080 |
| Dashboard  | http://localhost:3000 |

`make setup` creates `engine.env` (Kafka, Postgres, Redis) from defaults that work with the bundled Compose stack. Full steps: **[SETUP.md §1](./SETUP.md#1-hosting-with-docker-recommended)**.

**Running engine or dashboard from source on your own machine?**  
Follow **[SETUP.md §2 — Native development](./SETUP.md#2-native-development-hosting-for-code-changes)**.

Webhook message format, publishing, and verifying delivery: **[SETUP.md](./SETUP.md)**.

---

## Documentation

| Guide | Description |
|-------|-------------|
| [SETUP.md](./SETUP.md) | Hosting (Docker + native dev), message schema, publish and verify webhooks |
| [docs/deployment.md](./docs/deployment.md) | Production deployment, `engine.env`, publishing new image versions |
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
├── images/       Dashboard screenshots
└── docs/         Full documentation
```

---

## License

MIT
