# Consumer Developer Guide

This guide is for **application developers** who integrate their services with KafkaHook. You publish webhook instructions to Kafka; KafkaHook delivers them and records the outcome.

If you need a quick local test, start with [SETUP.md](../SETUP.md). This document covers **best practices**, **production patterns**, and **operational guidance**.

---

## Mental model

```
Your Service                    KafkaHook                    Target Service
─────────────                   ─────────                    ──────────────
                                
  business logic                                                    
       │                                                            
       │  publish JSON                                 HTTP request
       ▼  to Kafka          consume → deliver ──────────────────────▶
  { url, method,                                              
    payload }              logs result to Postgres                   
                           exposes via API / dashboard               
```

**You are responsible for:**
- Publishing valid messages to the correct Kafka topic
- Choosing target URLs and authentication headers
- Handling idempotency on the receiving end (retries may duplicate delivery)

**KafkaHook is responsible for:**
- Reliable HTTP delivery with timeouts
- Retry scheduling on failure
- Audit logging and observability

---

## Message contract

Every Kafka message **value** must be a JSON object:

```json
{
  "url": "https://api.example.com/webhooks/orders",
  "method": "POST",
  "headers": {
    "Authorization": "Bearer <token>",
    "Content-Type": "application/json",
    "X-Idempotency-Key": "order-123"
  },
  "payload": {
    "event": "order.created",
    "order_id": "ord_123",
    "amount": 4999
  },
  "fields": ["event", "order_id", "amount"],
  "scheduled_at": "2026-06-01T15:00:00Z"
}
```

| Field | Required | Notes |
|-------|----------|-------|
| `url` | Yes | Must be reachable from the KafkaHook engine network |
| `method` | Yes | `GET`, `POST`, `PUT`, `PATCH`, `DELETE` |
| `headers` | No | Forwarded as-is. Set auth, content-type, idempotency keys here |
| `payload` | No | JSON body. Omitted for `GET` |
| `fields` | No | Whitelist of top-level `payload` keys to send |
| `scheduled_at` | No | ISO 8601 UTC. If future, delivery is delayed |

### Validation failures

Messages missing `url` or `method`, or with invalid JSON, are **silently skipped** (logged by engine, Kafka offset committed). Your app will see no delivery log. Validate before publishing.

---

## Best practices for publishing

### 1. Use a dedicated Kafka topic per environment

| Environment | Topic example |
|-------------|---------------|
| Development | `webhooks-dev` |
| Staging | `webhooks-staging` |
| Production | `webhooks` |

Each engine instance consumes all topics registered in its Postgres `topic_configs` table. Run separate engine instances per environment, or use different topic names per environment on a shared cluster.

Create topics via the dashboard or API before publishing. Use **Sync from Kafka** to import topics that already exist in the cluster.

### 2. Include correlation data in the payload

KafkaHook assigns a `message_id` (UUID) at consume time. You cannot set it from the producer. Instead:

```json
{
  "payload": {
    "correlation_id": "your-internal-id-123",
    "event": "payment.completed"
  }
}
```

Use `correlation_id` to join KafkaHook logs back to your domain events.

### 3. Set idempotency headers

Retries can cause duplicate HTTP requests. Pass an idempotency key your target API understands:

```json
{
  "headers": {
    "X-Idempotency-Key": "payment-abc-123",
    "X-Webhook-Source": "billing-service"
  }
}
```

### 4. Use `fields` to avoid leaking internal data

If your event object has fields the target should not see:

```json
{
  "payload": {
    "order_id": "ord_1",
    "status": "shipped",
    "_internal_trace": "do-not-send"
  },
  "fields": ["order_id", "status"]
}
```

Only `order_id` and `status` are sent in the HTTP body.

### 5. Prefer async publishing

Publish to Kafka and return immediately. Do not block your API response on webhook delivery.

```python
# Good: fire-and-forget to Kafka
producer.produce('webhooks', json.dumps(webhook_msg))
producer.flush(timeout=5)

# Bad: HTTP call to target from your service (bypasses KafkaHook)
requests.post(target_url, json=payload)
```

### 6. Use `scheduled_at` for delayed notifications

Reminders, grace periods, or "send after 24 hours":

```json
{
  "url": "https://api.example.com/reminders",
  "method": "POST",
  "payload": { "user_id": "u_1", "type": "trial_expiring" },
  "scheduled_at": "2026-06-02T09:00:00Z"
}
```

Until delivery time, the message appears in `GET /api/v1/scheduled` and the dashboard **Scheduled** page.

---

## Configuring retry policy

Retries are configured per Kafka topic name via the **Topics API** or dashboard.

```bash
curl -X POST http://localhost:8080/api/v1/topics \
  -H "Content-Type: application/json" \
  -d '{
    "topic_name": "webhooks",
    "partition_count": 6,
    "replication_factor": 1,
    "max_retries": 5,
    "retry_strategy": "exponential",
    "retry_interval_seconds": 30
  }'
```

| Field | Effect |
|-------|--------|
| `partition_count` | Kafka partitions (immutable after create; affects throughput) |
| `replication_factor` | Kafka replication factor (immutable after create) |
| `max_retries` | Number of retries after the first failed attempt (`0` = no retries) |
| `retry_strategy` | `fixed` — same interval every time; `exponential` — doubles each attempt |
| `retry_interval_seconds` | Base delay in seconds |

**Backoff examples** (exponential, base 30s):

| Attempt | Delay before retry |
|---------|-------------------|
| 1 (initial) | immediate |
| 2 | 30s |
| 3 | 60s |
| 4 | 120s |
| 5 | 240s |
| 6 | dead (if max_retries = 5) |

> Retry policy is matched by the Kafka topic the message was consumed from, not by any field inside your message.

---

## Verifying delivery

### Dashboard (recommended for humans)

| Page | Use when |
|------|----------|
| **Logs** | Check if a specific webhook was delivered |
| **Stats** | Monitor overall health (success vs failed vs dead) |
| **Scheduled** | Confirm a delayed message is queued |

### API (recommended for automation)

```bash
# Latest logs
curl "http://localhost:8080/api/v1/logs?limit=20&status=failed"

# Filter by time range (RFC3339)
curl "http://localhost:8080/api/v1/logs?from=2026-05-29T00:00:00Z&to=2026-05-29T23:59:59Z"

# Full detail including response body
curl "http://localhost:8080/api/v1/logs/<log-id>"

# Health check for monitoring
curl http://localhost:8080/health
```

### Status interpretation

| Status | Your action |
|--------|-------------|
| `success` | Done. Target returned 2xx. |
| `failed` | Investigate. May auto-retry if policy allows. |
| `retrying` | In progress. Wait for next attempt. |
| `dead` | All retries exhausted. Manual intervention needed. |
| *(in Scheduled API)* | Not yet delivered. Cancel if no longer needed. |

### Polling pattern

```bash
# Wait for delivery (simple shell loop)
for i in $(seq 1 10); do
  STATUS=$(curl -s "http://localhost:8080/api/v1/logs?limit=1" | jq -r '.data[0].status')
  echo "Attempt $i: $STATUS"
  [ "$STATUS" = "success" ] && break
  sleep 2
done
```

In production, poll `/api/v1/logs` filtered by your `correlation_id` in the payload, or integrate with your existing alerting on `failed` / `dead` counts from `/api/v1/stats`.

---

## Producer integration examples

### When to use which client

| Language | Library | Notes |
|----------|---------|-------|
| Node.js | [kafkajs](https://kafka.js.org/) | Widely used, good TypeScript support |
| Python | [confluent-kafka](https://docs.confluent.io/kafka-clients/python/current/overview.html) | Production-grade |
| Go | [segmentio/kafka-go](https://github.com/segmentio/kafka-go) | Same library the engine uses |
| Java | Apache Kafka client | Standard for JVM services |
| Any | REST proxy / bridge | Only if you cannot use a Kafka client (not built into KafkaHook) |

### Node.js producer wrapper (recommended pattern)

```typescript
import { Kafka, Producer } from 'kafkajs'

interface WebhookMessage {
  url: string
  method: string
  headers?: Record<string, string>
  payload?: Record<string, unknown>
  fields?: string[]
  scheduled_at?: string
}

export class WebhookPublisher {
  private producer: Producer

  constructor(brokers: string[], private topic: string) {
    const kafka = new Kafka({ brokers })
    this.producer = kafka.producer()
  }

  async connect() {
    await this.producer.connect()
  }

  async publish(msg: WebhookMessage) {
    if (!msg.url || !msg.method) {
      throw new Error('url and method are required')
    }
    await this.producer.send({
      topic: this.topic,
      messages: [{ value: JSON.stringify(msg) }],
    })
  }

  async disconnect() {
    await this.producer.disconnect()
  }
}
```

### Error handling on publish

| Failure | What to do |
|---------|------------|
| Kafka broker down | Buffer locally or fail the business transaction; retry publish |
| Serialisation error | Fix before publish — message will never be delivered |
| Message too large | Kafka default limit is ~1MB; keep payloads reasonable |

KafkaHook does not acknowledge producer publishes. Use Kafka's producer acks (`acks=all` recommended) for durability.

---

## Production checklist

- [ ] Target URLs are reachable from the engine's network (not `localhost` unless target is on same host)
- [ ] Retry policy configured for your topic via Topics API
- [ ] Idempotency keys set for non-idempotent target endpoints
- [ ] Monitoring on `/health` and `/api/v1/stats` (`dead_count`, `failed_count`)
- [ ] Alerting when `dead_count` increases
- [ ] Separate Kafka topics and engine instances per environment
- [ ] Kafka producer uses `acks=all` and appropriate retries
- [ ] Secrets (API keys) passed via `headers`, not in URLs
- [ ] Target endpoints return 2xx only on successful processing

---

## Anti-patterns

| Don't | Why |
|-------|-----|
| Publish to Kafka and also call the URL directly | Duplicates delivery, bypasses retry/logging |
| Put secrets in the `url` query string | Logged in `delivery_logs` |
| Rely on `POST /logs/:id/retry` for re-delivery | Currently status-only; does not re-enqueue |
| Assume exactly-once delivery | Retries and crashes can cause duplicates |
| Use huge payloads (>1MB) | May hit Kafka or HTTP limits |
| Block user requests on webhook delivery | Publish async; verify via logs |

---

## FAQ

**Q: Can I submit webhooks via HTTP to KafkaHook?**  
A: No. Only Kafka messages are accepted for delivery instructions.

**Q: How do I cancel a scheduled webhook?**  
A: `DELETE /api/v1/scheduled/:id` or the dashboard Scheduled page.

**Q: Where is my `message_id`?**  
A: Assigned by the engine at consume time. Find it in delivery logs after processing.

**Q: What HTTP status codes count as success?**  
A: Any 2xx response.

**Q: Can I route different messages to different retry policies?**  
A: Yes — use separate Kafka topics. Each topic has its own retry policy in `topic_configs`. Policy is not configurable per individual message.

---

## Further reading

- [SETUP.md](../SETUP.md) — quick local test
- [Architecture](./architecture.md) — what happens in the background
- [Deployment](./deployment.md) — running KafkaHook in production
