# Deployment Guide

This guide covers how to deploy KafkaHook in development, staging, and production environments using Docker, Docker Compose, and custom infrastructure.

---

## Deployment models

| Model | When to use | Components |
|-------|-------------|------------|
| **Local dev (hybrid)** | Active development | Docker for infra only; engine + dashboard run natively |
| **Docker Compose (full stack)** | Staging, demos, small deployments | All services in containers |
| **Custom / Kubernetes** | Production at scale | Engine, dashboard, and managed Kafka/Postgres/Redis |

---

## Architecture in production

```
                    ┌─────────────────────────────────────────┐
                    │              Your VPC / Network          │
                    │                                          │
  Your Apps ──▶    │  Kafka Cluster                           │
  (producers)       │       │                                  │
                    │       ▼                                  │
                    │  ┌─────────────┐    ┌───────────────┐   │
                    │  │   Engine    │───▶│  Target URLs  │   │
                    │  │  (stateless)│    │  (external)   │   │
                    │  └──────┬──────┘    └───────────────┘   │
                    │         │                                │
                    │    ┌────┴────┐                           │
                    │    ▼         ▼                           │
                    │ Postgres  Redis                          │
                    │                                          │
                    │  ┌─────────────┐                         │
                    │  │  Dashboard  │── users (browser)      │
                    │  │  (nginx)    │                         │
                    │  └─────────────┘                         │
                    └─────────────────────────────────────────┘
```

**Stateless:** Engine instances can be horizontally scaled with caveats (see Scaling section).  
**Stateful:** Postgres (audit logs), Redis (delay queue), Kafka (ingress).

---

## Option 1 — Local development (hybrid)

Best for engineers actively changing code.

### Start infrastructure only

```bash
cd infra
docker compose -f docker-compose.dev.yml up -d
```

Services started:

| Service | Container | Port |
|---------|-----------|------|
| Zookeeper | `kafkahook-dev-zookeeper` | 2181 |
| Kafka | `kafkahook-dev-kafka` | 9092 |
| Redis | `kafkahook-dev-redis` | 6379 |
| Postgres | `kafkahook-dev-postgres` | 5432 |

### Run engine natively

```bash
cd engine
cp .env.example .env
make run
```

### Run dashboard natively

```bash
cd dashboard
cp .env.example .env   # VITE_API_BASE_URL=http://localhost:8080
npm run dev            # http://localhost:5173
```

### Stop

```bash
# Ctrl+C engine and dashboard
cd infra
docker compose -f docker-compose.dev.yml down
```

To wipe Postgres data: `docker compose -f docker-compose.dev.yml down -v`

---

## Option 2 — Full Docker Compose stack

Best for staging, integration testing, and small single-node deployments.

### Build and start

```bash
cd infra
make setup    # creates .env and engine.env from examples
# edit engine.env — KAFKA_BROKERS, POSTGRES_DSN, REDIS_ADDR (defaults use compose service names)
docker compose build
docker compose up -d
```

`docker-compose.yml` loads engine config from `engine.env` via `env_file`. Do not commit `engine.env` — only `engine.env.example` is tracked in git.

### Services

| Service | URL | Image |
|---------|-----|-------|
| Engine API | http://localhost:8080 | Built from `engine/Dockerfile` |
| Dashboard | http://localhost:3000 | Built from `dashboard/Dockerfile` |
| Kafka | localhost:9092 | `confluentinc/cp-kafka:7.5.0` |
| Postgres | localhost:5432 | `postgres:16-alpine` |
| Redis | localhost:6379 | `redis:7-alpine` |

### Health checks

```bash
curl http://localhost:8080/health
# {"status":"ok"}

docker compose ps   # postgres and redis show "healthy"
```

### Logs

```bash
docker compose logs -f engine
docker compose logs -f dashboard
```

### Stop

```bash
cd infra
docker compose down
```

---

## Docker images

### Engine (`engine/Dockerfile`)

Multi-stage build:

1. **Builder** — `golang:1.22-alpine`, compiles static binary
2. **Runtime** — `alpine:3.19` with `ca-certificates` and `tzdata`

```
/app/kafkahook          # binary
/app/migrations/        # SQL migrations (run on startup)
```

- Exposes port **8080**
- Migrations run automatically via `golang-migrate` in `main.go`
- No shell required at runtime
- **Runtime config via environment** — pass `KAFKA_BROKERS`, `POSTGRES_DSN`, `REDIS_ADDR`, etc. at container start (`env_file` in Compose or `docker run --env-file`). Nothing is baked into the image except the binary and migrations.

**Build manually:**

```bash
cd engine
docker build -t kafkahook-engine:latest .
```

### Dashboard (`dashboard/Dockerfile`)

Multi-stage build:

1. **Builder** — `node:20-alpine`, `npm ci && npm run build`
2. **Runtime** — `nginx:alpine` serving static files

**Build args:**

| Arg | Default | Purpose |
|-----|---------|---------|
| `VITE_API_BASE_URL` | `http://localhost:8080` | Baked into JS at build time |

> **Important:** `VITE_API_BASE_URL` is embedded at **build time**, not runtime. Rebuild the dashboard image if the API URL changes.

**nginx.conf** provides:
- SPA routing (`try_files` → `index.html`)
- `/api` proxy to `http://engine:8080` (Docker network)

**Build manually:**

```bash
cd dashboard
docker build \
  --build-arg VITE_API_BASE_URL=http://localhost:8080 \
  -t kafkahook-dashboard:latest .
```

---

## Environment variables

Engine settings are **not baked into the Docker image**. Pass them at container start.

### Docker Compose (`infra/`)

```bash
cd infra
make setup    # creates .env and engine.env from examples
```

Edit **`infra/engine.env`** for Kafka, Postgres, and Redis URLs.  
Edit **`infra/.env`** for Docker Hub username and dashboard build args.

`docker-compose.yml` loads engine config via:

```yaml
engine:
  env_file:
    - engine.env
```

Template: [`infra/engine.env.example`](../infra/engine.env.example)

### Standalone `docker run` (pulled image)

```bash
cp infra/engine.env.example engine.env
# edit KAFKA_BROKERS, POSTGRES_DSN, REDIS_ADDR for your hosts

docker run -d --name kafkahook-engine \
  --env-file engine.env \
  -p 8080:8080 \
  youruser/kafkahook-engine:latest
```

### Local development (no Docker)

Use **`engine/.env`** (copy from `engine/.env.example`) when running `make run` in the engine folder.

### Engine (required)

| Variable | Example | Description |
|----------|---------|-------------|
| `KAFKA_BROKERS` | `kafka:29092` | Comma-separated broker list |
| `KAFKA_GROUP_ID` | `kafkahook-consumer` | Consumer group ID (used in `group` consumer mode) |
| `KAFKA_CONSUMER_MODE` | `group` | `standalone` (one reader per partition, dev) or `group` (consumer group, prod) |
| `KAFKA_AUTO_IMPORT_TOPICS` | `true` | Import existing Kafka topics into Postgres on startup |
| `POSTGRES_DSN` | `postgres://user:pass@host:5432/kafkahook?sslmode=disable` | Postgres connection string |
| `REDIS_ADDR` | `redis:6379` | Redis address |

### Engine (optional)

| Variable | Default | Description |
|----------|---------|-------------|
| `API_PORT` | `8080` | HTTP API listen port |
| `LOG_LEVEL` | `info` | Loaded but not yet wired to zap |
| `DELIVERY_WORKER_MAX` | `32` | Max concurrent HTTP delivery workers |
| `CORS_ALLOWED_ORIGINS` | `http://localhost:5173,http://localhost:3000` | Comma-separated allowed browser origins |

### Dashboard (build-time)

| Variable | Example | Description |
|----------|---------|-------------|
| `VITE_API_BASE_URL` | `http://localhost:8080` | Engine API URL embedded in JS bundle |

### Docker Compose internal networking

Inside `infra/docker-compose.yml`, services use Docker DNS names:

| From | Connect to | Address |
|------|------------|---------|
| Engine | Kafka | `kafka:29092` |
| Engine | Postgres | `postgres:5432` |
| Engine | Redis | `redis:6379` |
| Dashboard nginx | Engine | `engine:8080` |
| Host machine | Kafka | `localhost:9092` |
| Host machine | Engine API | `localhost:8080` |

Producers running **on the host** publish to `localhost:9092`.  
Producers running **inside Docker** publish to `kafka:29092`.

---

## Production deployment checklist

### Infrastructure

- [ ] **Kafka** — durable cluster with replication; topic created with appropriate partitions
- [ ] **Postgres** — managed service or HA cluster; regular backups
- [ ] **Redis** — persistent volume or managed Redis; data loss = lost pending scheduled/retry messages
- [ ] **Network** — engine can reach target webhook URLs (egress rules)
- [ ] **DNS/TLS** — if exposing dashboard publicly, use HTTPS reverse proxy

### Engine

- [ ] `infra/engine.env` created from `engine.env.example` and all required vars set
- [ ] `KAFKA_BROKERS`, `POSTGRES_DSN`, `REDIS_ADDR` point at production hosts (not localhost)
- [ ] `POSTGRES_DSN` uses `sslmode=require` in production
- [ ] `KAFKA_CONSUMER_MODE=group` (avoids replaying all messages on restart)
- [ ] `KAFKA_GROUP_ID` unique per engine deployment (not shared across unrelated environments)
- [ ] Health check configured: `GET /health` → 200
- [ ] Resource limits: CPU/memory based on throughput (start with 512MB RAM, 0.5 CPU)
- [ ] `restart: unless-stopped` or orchestrator restart policy
- [ ] Logs shipped to your aggregation stack (engine uses structured zap JSON logs)

### Dashboard

- [ ] Rebuilt with correct `VITE_API_BASE_URL` for your environment
- [ ] Served behind HTTPS (nginx, ALB, or ingress)
- [ ] `CORS_ALLOWED_ORIGINS` on engine matches dashboard URL

### Security (not built-in today)

- [ ] Place engine API behind internal network or VPN
- [ ] Add authentication before exposing dashboard publicly
- [ ] Rotate Postgres and Kafka credentials
- [ ] Do not commit `.env`, `engine.env`, or other secret files

### Observability

- [ ] Monitor `GET /health` (liveness)
- [ ] Alert on `dead_count` from `GET /api/v1/stats`
- [ ] Alert on engine container restarts
- [ ] Monitor Kafka consumer lag for `KAFKA_GROUP_ID`

---

## Publishing to Docker Hub

```bash
cd infra
make setup    # creates .env and engine.env from examples
# Set DOCKERHUB_USER=your-dockerhub-username in .env
# Set KAFKA_BROKERS, POSTGRES_DSN, REDIS_ADDR in engine.env for the target environment

docker login
make build
make push
```

This builds and pushes:

- `youruser/kafkahook-engine:${IMAGE_TAG}` (default tag: `latest`)
- `youruser/kafkahook-dashboard:${IMAGE_TAG}`

Configure build-time dashboard settings in `infra/.env`:

| Variable | Purpose |
|----------|---------|
| `DOCKERHUB_USER` | Your Docker Hub namespace (required for push) |
| `IMAGE_TAG` | Image tag, e.g. `latest` or `1.0.0` |
| `VITE_API_BASE_URL` | API URL baked into the dashboard bundle |
| `VITE_DISPLAY_TIMEZONE` | Timezone for dashboard timestamps |

Configure engine runtime settings in `infra/engine.env` (template: `engine.env.example`):

| Variable | Purpose |
|----------|---------|
| `KAFKA_BROKERS` | Comma-separated broker list |
| `POSTGRES_DSN` | Postgres connection string |
| `REDIS_ADDR` | Redis host:port |
| `KAFKA_CONSUMER_MODE` | `group` for production (recommended) |

Pull and run elsewhere:

```bash
export DOCKERHUB_USER=youruser
cd infra
make setup    # creates engine.env if missing
# edit engine.env for your Kafka/Postgres/Redis endpoints

make pull
docker compose up -d --no-build engine dashboard
```

You still need Kafka, Postgres, and Redis — either via compose or managed services. When using managed services, update `engine.env` with external hostnames before `docker compose up`.

---

## Scaling considerations

### Current limitations

| Area | Limitation |
|------|------------|
| Kafka consumer | `ConsumerManager` scales readers with partition count; use `group` mode + multiple engine replicas for horizontal scale |
| Redis scheduler | Shared sorted set — multiple engines can poll the same Redis key (race handled by ZREM) |
| Delivery workers | Dynamic pool sized to `min(total partitions, DELIVERY_WORKER_MAX)` per engine instance |
| Retry policy | Per Kafka topic name (registered in `topic_configs`) |

### Horizontal scaling (multiple engine instances)

```
                    Kafka (3 partitions)
                    ┌───┬───┬───┐
                    │ P0│ P1│ P2│
                    └───┴───┴───┘
                      │   │   │
              ┌───────┘   │   └───────┐
              ▼           ▼           ▼
         Engine-1    Engine-2    Engine-3
         (same       (same       (same
          group)      group)      group)
              │           │           │
              └───────────┼───────────┘
                          ▼
                    Shared Postgres + Redis
```

Requirements:
- Increase Kafka topic partitions
- Run N engine instances with the **same** `KAFKA_GROUP_ID`
- Shared Postgres and Redis
- Dashboard can point to any engine instance (read-only API)

### What not to scale independently

- Do not run multiple engines with **different** `KAFKA_GROUP_ID` on the same topic without intent — each group receives all messages (duplicate deliveries)

---

## Database operations

### Migrations

Automatic on engine startup. Manual control:

```bash
cd engine
make migrate-up
make migrate-down
```

### Backup Postgres

```bash
docker exec kafkahook-postgres pg_dump -U kafkahook kafkahook > backup.sql
```

`delivery_logs` is your audit trail — back this up regularly.

### Redis data

Redis holds pending scheduled/retry messages only. Losing Redis means:
- Pending messages disappear
- Already-delivered logs in Postgres are unaffected

For production, use Redis persistence (AOF/RDB) or accept re-publishing from your producers.

---

## Reverse proxy example (production dashboard + API)

If serving dashboard and API on the same domain:

```nginx
server {
    listen 443 ssl;
    server_name kafkahook.example.com;

    # Dashboard static files
    location / {
        root /var/www/kafkahook-dashboard;
        try_files $uri $uri/ /index.html;
    }

    # API proxy
    location /api {
        proxy_pass http://engine-internal:8080;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
    }
}
```

Build dashboard with `VITE_API_BASE_URL=https://kafkahook.example.com` so the browser calls the same origin.

Set engine `CORS_ALLOWED_ORIGINS=https://kafkahook.example.com`.

---

## Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| Engine exits on start | Postgres/Redis/Kafka unreachable | Check `docker compose ps`, verify env vars |
| Dashboard shows CORS errors | Origin not in `CORS_ALLOWED_ORIGINS` | Add dashboard URL, restart engine |
| Dashboard API calls fail | Wrong `VITE_API_BASE_URL` at build time | Rebuild dashboard image with correct URL |
| Webhooks not delivered | Topic not registered or engine not running | Create/sync topic in dashboard; check engine logs |
| `dead_count` increasing | Target URLs failing | Check logs detail, fix target or retry policy |
| Scheduled messages lost | Redis restarted without persistence | Re-publish or enable Redis AOF |
| Migrations fail | Schema drift | Check `engine/migrations/`, run `migrate-down` then `migrate-up` in dev only |

### Useful commands

```bash
# Engine logs
docker compose logs -f engine

# Kafka consumer lag (inside kafka container)
docker exec kafkahook-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group kafkahook-consumer

# Redis scheduled queue size
docker exec kafkahook-redis redis-cli ZCARD kafkahook:scheduled

# Postgres log count
docker exec kafkahook-postgres psql -U kafkahook -d kafkahook \
  -c "SELECT status, COUNT(*) FROM delivery_logs GROUP BY status;"
```

---

## Environment-specific compose overrides

For multiple environments, use compose override files:

```bash
# Staging
docker compose -f docker-compose.yml -f docker-compose.staging.yml up -d

# Production
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d
```

Example `docker-compose.prod.yml` snippet:

```yaml
services:
  engine:
    environment:
      LOG_LEVEL: warn
      CORS_ALLOWED_ORIGINS: https://kafkahook.example.com
    deploy:
      resources:
        limits:
          memory: 1G

  dashboard:
    build:
      args:
        VITE_API_BASE_URL: https://kafkahook.example.com
```

---

## Further reading

- [SETUP.md](../SETUP.md) — quick local test
- [Architecture](./architecture.md) — how components interact
- [Consumer Guide](./consumer-guide.md) — for teams publishing webhooks
- [Contributing Guide](./contributing.md) — for engineers changing the codebase
- [README.md](../README.md) — project overview
