# Contributing Guide

This guide is for **contribution developers** — engineers who want to fix bugs, add features, improve tests, or extend KafkaHook's engine or dashboard.

---

## Before you start

1. Read [Architecture](./architecture.md) to understand message flow and package boundaries
2. Read the Cursor rules in `.cursor/rules/backend.mdc` and `.cursor/rules/frontend.mdc` — these are enforced project conventions
3. Run the project locally (see [SETUP.md](../SETUP.md))

---

## Repository structure

```
kafkahook/
├── engine/                    Go backend
│   ├── cmd/main.go            Composition root — wiring only
│   ├── config/                Environment variable loading
│   ├── migrations/            SQL migrations (golang-migrate)
│   └── internal/
│       ├── consumer/          Kafka consumer
│       ├── pipeline/          Message routing
│       ├── scheduler/         Redis delay queue
│       ├── delivery/          HTTP worker + retry logic
│       ├── store/             Postgres queries
│       ├── api/handlers/      Gin HTTP handlers
│       ├── models/            Shared structs and enums
│       └── mocks/             Test mocks
├── dashboard/                 React + Vite frontend
│   └── src/
│       ├── features/          Feature modules (logs, topics, stats, scheduled)
│       ├── components/        Shared UI and layout
│       └── lib/               API client, query keys, types
├── infra/                     Docker Compose files
└── docs/                      Documentation
```

---

## Golden rules

### Engine

| Rule | Rationale |
|------|-----------|
| One package, one responsibility | Prevents tangled dependencies |
| `consumer` does not call `delivery` directly | Use channels |
| `delivery` does not know about Kafka | Retry logic lives only in `delivery` |
| `store` has no business logic | SQL only, parameterised queries |
| `api/handlers` delegate to services/store | No business logic in handlers |
| `models` has structs/enums only | No functions with logic |
| Every exported function has a godoc comment | Public API documentation |
| Errors wrapped with context: `fmt.Errorf("pkg.Func: %w", err)` | Traceability |
| No `panic()` except in `main.go` startup | Resilient library code |
| No `SELECT *` | Explicit column lists |
| Context as first argument | Cancellation support |
| New env vars → update `engine/.env.example` and `infra/engine.env.example` | Discoverability |

### Dashboard

| Rule | Rationale |
|------|-----------|
| TypeScript only, no `any` | Type safety |
| TanStack Query for server state | No `useState` for API data |
| Query keys in `lib/queryKeys.ts` | Cache invalidation consistency |
| API calls in feature `hooks/` | Separation from components |
| Presentational components have no data fetching | Testability |
| React Hook Form + Zod for forms | Validation consistency |
| Routes only in `router.tsx` | Single routing source |
| Tailwind only, no inline styles | Consistent styling |

---

## Local development setup

### 1. Infrastructure

```bash
cd infra
docker compose -f docker-compose.dev.yml up -d
```

For the full Docker stack (engine in a container), use `make setup` and edit `infra/engine.env` instead of `engine/.env`. See [deployment.md](./deployment.md#environment-variables).

### 2. Engine

```bash
cd engine
cp .env.example .env
go mod tidy
make migrate-up    # optional — main.go runs migrations on start
make run
```

### 3. Dashboard

```bash
cd dashboard
cp .env.example .env
npm install
npm run dev
```

### 4. Verify

```bash
curl http://localhost:8080/health
cd engine && make test
cd dashboard && npm run build && npm test
```

---

## Making changes

### Choose the right package

Before writing code, ask:

| Change type | Package |
|-------------|---------|
| Kafka message parsing | `internal/consumer` |
| Route immediate vs scheduled | `internal/pipeline` |
| Delay queue, cancel, list scheduled | `internal/scheduler` |
| HTTP delivery, retries, backoff | `internal/delivery` |
| SQL queries | `internal/store` + `internal/store/queries/` |
| REST endpoint | `internal/api/handlers/` + `internal/api/router.go` |
| Shared struct | `internal/models/` |
| DB schema change | `migrations/` (never DDL in Go code) |
| Dashboard page | `dashboard/src/features/<feature>/` |

If unsure, read [Architecture](./architecture.md) first.

### Database migrations

```bash
cd engine
make migrate-create name=add_foo_column
# Edit migrations/000003_add_foo_column.up.sql and .down.sql
make migrate-up
```

Rules:
- Migrations live in `engine/migrations/`
- Never run raw DDL from Go code
- Every migration must have a `.down.sql`

### Adding an API endpoint

1. Add handler in `internal/api/handlers/`
2. Register route in `internal/api/router.go`
3. Add store method if persistence is needed
4. Add handler tests with `mocks.MockStore`
5. Update dashboard API client (`dashboard/src/lib/api.ts`) and feature hooks if UI-facing

### Adding a dashboard feature

Follow the feature folder pattern:

```
features/myfeature/
├── index.tsx           # Page component (route target)
├── types.ts            # Feature-specific types
├── components/         # Feature-only components
└── hooks/              # useQuery / useMutation hooks
```

---

## Testing

### Engine

```bash
cd engine
make test
```

| Package | Test style | External deps |
|---------|------------|---------------|
| `delivery` | Table-driven, `httptest.Server` | None |
| `consumer` | Mock Kafka reader | None |
| `scheduler` | Real Redis | Skips if Redis unavailable |
| `store` | Real Postgres in rolled-back tx | Skips if `POSTGRES_DSN` unset |
| `api/handlers` | `mocks.MockStore` + httptest | None |

Conventions:
- Table-driven tests with a `name` field per case
- Test names: `TestFunctionName_Scenario`
- Mocks in `internal/mocks/`
- No real Kafka in unit tests

### Dashboard

```bash
cd dashboard
npm test          # Vitest + MSW
npm run build     # TypeScript check + production build
```

- Hook tests use MSW handlers in `src/test/handlers.ts`
- Mock all API calls — no real backend in tests

### Before opening a PR

```bash
cd engine && make test
cd dashboard && npm run build && npm test
```

Zero failures required.

---

## Known gaps (good contribution targets)

| Gap | Suggested improvement |
|-----|----------------------|
| `POST /logs/:id/retry` is status-only | Schedule re-delivery via Redis scheduler |
| No `pipeline` package tests | Add table-driven routing tests |
| No `scheduled` handler tests | Add handler tests with mock scheduler |
| `LOG_LEVEL` env not wired to zap | Connect config to logger level |
| Manual retry does not re-enqueue | Wire retry API to `scheduler.Schedule` |
| No API authentication | Add middleware + config |
| HTTP timeout hardcoded (30s) | Move to env config |
| Single Kafka topic per instance | Multi-topic consumer design |

Pick one gap, discuss in an issue if large, implement with tests.

---

## Code review checklist

Before submitting:

- [ ] Code is in the correct package (see Golden Rules)
- [ ] No import cycles introduced
- [ ] Errors wrapped with context
- [ ] Tests added/updated for changed behaviour
- [ ] New env vars in `engine/.env.example` and `infra/engine.env.example` (when applicable)
- [ ] No duplicate logic — check `models/` and `store/` first
- [ ] `context.Context` passed as first arg where needed
- [ ] Dashboard: loading and error states handled
- [ ] No unrelated changes in the diff

---

## Git workflow

1. Create a feature branch from `main`
2. Make focused commits (one logical change per commit)
3. Ensure tests pass locally
4. Open a pull request with:
   - What changed and why
   - How to test manually
   - Any migration or env var changes

Do not force-push to `main`. Do not commit secrets (`.env` files).

---

## Style reference

### Error wrapping (Go)

```go
if err != nil {
    return fmt.Errorf("delivery.Deliver: insert log: %w", err)
}
```

### Store query (Go)

```go
func (s *PostgresStore) GetDeliveryLog(ctx context.Context, id string) (*models.DeliveryLog, error) {
    // parameterised SQL only
}
```

### Hook (Dashboard)

```typescript
export function useDeliveryLogs(filters?: LogListParams) {
  return useQuery({
    queryKey: queryKeys.logs.list(filters ?? {}),
    queryFn: () => getLogs(filters),
  })
}
```

---

## Getting help

- [Architecture](./architecture.md) — how components interact
- [PHASES.md](../PHASES.md) — planned features and phase order
- `.cursor/rules/backend.mdc` — engine coding standards
- `.cursor/rules/frontend.mdc` — dashboard coding standards

---

## Further reading

- [Architecture](./architecture.md)
- [Deployment](./deployment.md) — how your changes ship to production
- [Consumer Guide](./consumer-guide.md) — how users integrate with your changes
