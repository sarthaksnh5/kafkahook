# KafkaHook Documentation

Welcome to the KafkaHook documentation. This folder is the canonical reference for understanding, using, contributing to, and deploying the project.

---

## Who are you?

| I want to… | Start here |
|------------|------------|
| Send webhooks and verify delivery quickly | [Quick Start](../SETUP.md) — pull `helikan/kafkahook-*` images |
| Configure topics, partitions, and retry policies | [Topic Settings](./topic-settings.md) |
| Understand how the system works internally | [Architecture](./architecture.md) |
| Contribute code, fix bugs, or add features | [Contributing Guide](./contributing.md) |
| Deploy to production or Docker | [Deployment Guide](./deployment.md) |

---

## Screenshots

See the [dashboard screenshots](../README.md#screenshots) in the main README.

---

## Document index

| Document | Audience | Description |
|----------|----------|-------------|
| [../SETUP.md](../SETUP.md) | Everyone | Docker pull + run, message schema, publish and verify delivery |
| [architecture.md](./architecture.md) | Contributors, operators | End-to-end flow, background processing, data stores, status lifecycle |
| [topic-settings.md](./topic-settings.md) | Operators, developers | What each topic field does — partitions, replication, retries, sync |
| [consumer-guide.md](./consumer-guide.md) | Application developers | How to publish webhooks, retry policies, monitoring, production patterns |
| [contributing.md](./contributing.md) | Contributors | Repo structure, coding rules, testing, PR workflow |
| [deployment.md](./deployment.md) | DevOps / operators | Docker, compose, `engine.env` runtime config, scaling, production checklist |

---

## Project layout

```
kafkahook/
├── engine/          Go: Kafka consumer, HTTP delivery, REST API
├── dashboard/       React + Vite: monitoring and configuration UI
├── infra/           Docker Compose (dev infra + full stack)
│   ├── .env.example         Docker Hub + dashboard build args
│   ├── engine.env.example   Engine runtime config (Kafka, Postgres, Redis)
│   └── docker-compose.yml   Loads engine.env via env_file
├── docs/            This documentation
├── images/          Dashboard screenshots
├── SETUP.md         Quick-start guide for developers
├── README.md        Project overview
└── PHASES.md        Implementation roadmap
```
