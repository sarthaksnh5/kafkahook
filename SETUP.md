# KafkaHook — Developer Setup & Webhook Guide

> For full documentation see **[docs/](./docs/)** — architecture, consumer guide, contributing, and deployment.

This guide explains how to **send a webhook request** to a running KafkaHook instance and how to **check whether delivery succeeded**.

KafkaHook does not accept webhook instructions over HTTP. Your application publishes a JSON message to **Kafka**; the engine consumes it, delivers the HTTP request, and records the outcome.

---

## Prerequisites

Before sending webhooks, ensure these are running:

| Component | Local dev command | Default address |
|-----------|-------------------|-----------------|
| Infra (Kafka, Postgres, Redis) | `cd infra && docker compose -f docker-compose.dev.yml up -d` | Kafka: `localhost:9092` |
| Engine | `cd engine && cp .env.example .env && make run` | API: `http://localhost:8080` |
| Dashboard (optional) | `cd dashboard && cp .env.example .env && npm run dev` | UI: `http://localhost:5173` |

Set `VITE_DISPLAY_TIMEZONE=Asia/Kolkata` (or any [IANA timezone](https://en.wikipedia.org/wiki/List_of_tz_database_time_zones)) in `dashboard/.env` so scheduled times and logs display in your local timezone. Kafka `scheduled_at` values are always stored in UTC.

Verify the engine is healthy:

```bash
curl http://localhost:8080/health
# {"status":"ok"}
```

Default Kafka topics are managed via the **dashboard Topics page** or `POST /api/v1/topics`. See **[docs/topic-settings.md](./docs/topic-settings.md)** for what each field does.

> **Restart the engine** after pulling code changes (`Ctrl+C` then `make run`). `go run` does not hot-reload.

---

## How to send a webhook request

Publish a JSON message to the configured Kafka topic. The message body is the webhook instruction.

### Message schema

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `url` | string | yes | Target webhook URL |
| `method` | string | yes | HTTP method: `GET`, `POST`, `PUT`, `PATCH`, `DELETE` |
| `headers` | object | no | Request headers sent as-is to the target |
| `payload` | object | no | JSON body sent to the target |
| `fields` | string[] | no | If set, only these top-level `payload` keys are sent |
| `scheduled_at` | ISO 8601 datetime (UTC) | no | If in the future, delivery is delayed until this time. Always use UTC with a `Z` suffix, e.g. `2026-05-29T11:38:00Z`. `11:38` without `Z` is interpreted as UTC by the engine, not your local timezone. |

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

### Example — payload filtering with `fields`

Only `order_id` and `event` are sent in the HTTP body:

```json
{
  "url": "https://httpbin.org/post",
  "method": "POST",
  "payload": {
    "event": "order.created",
    "order_id": "ord_123",
    "internal_debug": "stripped"
  },
  "fields": ["event", "order_id"]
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

Use a time a few minutes in the future for testing:

```bash
date -u -d '+2 minutes' +%Y-%m-%dT%H:%M:%SZ
```

---

## Publishing messages

### Option 1 — Kafka console (quickest for local testing)

```bash
docker exec -it kafkahook-dev-kafka kafka-console-producer \
  --broker-list localhost:9092 \
  --topic webhooks
```

Paste a single-line JSON message and press Enter:

```json
{"url":"https://httpbin.org/post","method":"POST","headers":{"X-Test":"kafkahook"},"payload":{"event":"test","message":"hello"}}
```

### Option 2 — From your application (any language)

Use any Kafka client library. Publish the JSON string as the message **value** to topic `webhooks`.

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

**Go (segmentio/kafka-go)**

```go
import (
    "context"
    "encoding/json"
    "github.com/segmentio/kafka-go"
)

msg := map[string]any{
    "url":    "https://httpbin.org/post",
    "method": "POST",
    "payload": map[string]any{"event": "test"},
}
body, _ := json.Marshal(msg)

w := &kafka.Writer{Addr: kafka.TCP("localhost:9092"), Topic: "webhooks"}
_ = w.WriteMessages(context.Background(), kafka.Message{Value: body})
```

---

## How to check if delivery was successful

After publishing, KafkaHook processes the message within seconds. Use the **dashboard**, **REST API**, or both.

### Delivery status values

| Status | Meaning |
|--------|---------|
| `success` | Target URL returned a 2xx response |
| `failed` | Delivery failed; may be retried if topic retry policy allows |
| `retrying` | A retry is queued (automatic or manual status update) |
| `dead` | All retry attempts exhausted |
| `scheduled` | Message is waiting for `scheduled_at` (see Scheduled page, not yet delivered) |

---

### Option 1 — Dashboard (recommended)

Open **http://localhost:5173** (or **http://localhost:3000** when using Docker).

| Page | What to look for |
|------|------------------|
| **Logs** | New row appears after delivery. Green `success` badge = delivered. Red `failed` / gray `dead` = problem. Click a row for full request/response details. |
| **Stats** | Counters update (`success_count`, `failed_count`, etc.) |
| **Scheduled** | Future-dated messages appear here until their delivery time |

---

### Option 2 — REST API

**List recent delivery logs**

```bash
curl "http://localhost:8080/api/v1/logs?limit=10"
```

Response shape:

```json
{
  "data": [
    {
      "id": "uuid",
      "topic": "webhooks",
      "message_id": "uuid",
      "url": "https://httpbin.org/post",
      "method": "POST",
      "status": "success",
      "response_code": 200,
      "duration_ms": 342,
      "attempt_number": 1,
      "attempted_at": "2026-05-29T10:00:00Z"
    }
  ],
  "total": 1,
  "limit": 10,
  "offset": 0
}
```

**Filter by status**

```bash
curl "http://localhost:8080/api/v1/logs?status=success"
curl "http://localhost:8080/api/v1/logs?status=failed"
```

**Get a single log (full payload, headers, response body)**

```bash
curl "http://localhost:8080/api/v1/logs/<log-id>"
```

**Aggregate stats**

```bash
curl http://localhost:8080/api/v1/stats
```

**Check scheduled messages (not yet delivered)**

```bash
curl http://localhost:8080/api/v1/scheduled
```

---

## End-to-end local test (copy-paste)

```bash
# 1. Publish a test webhook
docker exec -it kafkahook-dev-kafka kafka-console-producer \
  --broker-list localhost:9092 \
  --topic webhooks
```

Paste:

```json
{"url":"https://httpbin.org/post","method":"POST","headers":{"X-Test":"kafkahook"},"payload":{"event":"test","message":"hello"}}
```

```bash
# 2. Wait a few seconds, then check logs
curl -s "http://localhost:8080/api/v1/logs?limit=1" | jq '.data[0] | {status, response_code, url, duration_ms}'
```

Expected for a successful delivery:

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
| No log appears | Engine not running or topic not registered | Check `curl localhost:8080/health`; create or sync the topic in the dashboard |
| Message ignored | Invalid JSON in Kafka value | Check engine logs; message must be valid JSON with `url` and `method` |
| Status `failed` | Target URL unreachable or returned non-2xx | Open log detail — inspect `response_code` and `response_body` |
| Status `scheduled` in Scheduled page | `scheduled_at` is in the future | Wait until scheduled time, or cancel via dashboard / `DELETE /api/v1/scheduled/:id` |
| CORS errors in dashboard | Engine not restarted after config change | Restart engine; ensure `CORS_ALLOWED_ORIGINS` includes your dashboard URL |

---

## Related docs

- [README.md](./README.md) — architecture overview and Docker deployment
