# Topic Settings Reference

This guide explains every field on the **Topics** page and how it affects Kafka, the engine, and webhook delivery.

---

## Overview

A KafkaHook **topic** is both:

1. A **real Kafka topic** in your cluster (where your apps publish webhook instructions)
2. A **Postgres configuration row** (retry policy + metadata the engine uses at runtime)

Creating a topic in the dashboard provisions Kafka **and** registers the topic with the engine. The engine then starts consumers and sizes its delivery worker pool from registered topics.

---

## Field reference

### `topic_name`

| | |
|---|---|
| **What it is** | The Kafka topic name your producers must publish to |
| **Set when** | Create only — **immutable** on edit |
| **Affects** | Kafka topic name, consumer subscriptions, delivery log `topic` column, retry policy lookup |
| **Example** | `webhooks`, `orders-events`, `webhooks-staging` |

Your application publishes JSON webhook instructions to this exact Kafka topic name.

---

### `partition_count`

| | |
|---|---|
| **What it is** | Number of Kafka partitions for this topic |
| **Set when** | Create; can be **increased** on edit (never decreased via dashboard) |
| **Affects** | Kafka parallelism, number of consumer readers (standalone mode), delivery worker pool sizing |
| **Typical values** | `1` local dev, `6–12` moderate throughput, higher for scale-out |

**How the engine uses it:**

```
delivery workers for this engine = min(sum(partition_count across all topics), DELIVERY_WORKER_MAX)
```

- **Standalone mode** (`KAFKA_CONSUMER_MODE=standalone`, dev): one Kafka reader per partition
- **Group mode** (`KAFKA_CONSUMER_MODE=group`, prod): consumer group shares partitions across engine replicas

More partitions allow more parallel message consumption and HTTP delivery — up to `DELIVERY_WORKER_MAX` (default 32).

**To reduce partitions:** delete the topic and recreate (delivery logs are kept). Kafka does not support reducing partition count.

---

### `replication_factor`

| | |
|---|---|
| **What it is** | How many Kafka broker copies exist for each partition |
| **Set when** | Create only — **immutable** on edit |
| **Affects** | Kafka durability and fault tolerance only (not engine worker count) |
| **Typical values** | `1` single-broker dev, `3` production multi-broker cluster |

Must be `<=` the number of Kafka brokers in the cluster. The API returns an error if you request more replicas than brokers.

---

### `kafka_status`

| | |
|---|---|
| **What it is** | Engine view of Kafka provisioning state (`active`, `pending`, `error`) |
| **Set when** | Automatically by the engine |
| **Affects** | Dashboard display only — not used for delivery logic |

| Value | Meaning |
|-------|---------|
| `active` | Topic exists in Kafka and Postgres |
| `pending` | Create in progress |
| `error` | Kafka provisioning failed |

---

### `max_retries`

| | |
|---|---|
| **What it is** | How many times to retry after the first failed HTTP delivery |
| **Set when** | Create or edit |
| **Affects** | Retry scheduling in Redis when delivery returns non-2xx or times out |
| **Example** | `3` = 1 initial attempt + up to 3 retries, then `dead` |

`0` means no retries — first failure goes straight to `dead` status.

---

### `retry_strategy`

| | |
|---|---|
| **What it is** | How delay between retries is calculated |
| **Set when** | Create or edit |
| **Values** | `fixed` or `exponential` |
| **Affects** | Redis delay queue timing between retry attempts |

| Strategy | Delay formula |
|----------|---------------|
| `fixed` | `retry_interval_seconds` every time |
| `exponential` | `retry_interval_seconds × 2^(attempt-1)` |

Example with `exponential`, base `30s`: 30s → 60s → 120s → 240s.

---

### `retry_interval_seconds`

| | |
|---|---|
| **What it is** | Base delay in seconds between retry attempts |
| **Set when** | Create or edit |
| **Affects** | Redis sorted-set score for scheduled retries |
| **Typical values** | `30` for fast retry, `60–300` for rate-limited targets |

---

## Engine environment variables (related)

| Variable | Default | What it affects |
|----------|---------|-----------------|
| `DELIVERY_WORKER_MAX` | `32` | Cap on concurrent HTTP delivery goroutines |
| `KAFKA_CONSUMER_MODE` | `standalone` (dev) | How consumers attach to partitions |
| `KAFKA_AUTO_IMPORT_TOPICS` | `true` | Import existing Kafka topics on startup |
| `KAFKA_GROUP_ID` | `kafkahook-consumer` | Consumer group prefix in group mode |

---

## Sync from Kafka

Use **Sync from Kafka** when:

- A topic was created directly in Kafka (outside the dashboard)
- Partition count in the dashboard is stale after a manual `kafka-topics --alter`
- A previous create failed partway (Kafka topic exists but dashboard row is missing)

Sync will:

- **Import** topics that exist in Kafka but not in Postgres (default retry policy applied)
- **Update** `partition_count` and `replication_factor` for topics already registered

Sync does **not** change retry policy fields — only Kafka metadata.

---

## Common workflows

### Create a new webhook topic with throughput headroom

1. Topics → **New topic**
2. Set `partition_count` to desired parallelism (e.g. `6`)
3. Set `replication_factor` to `1` (dev) or `3` (prod)
4. Configure retry policy
5. Publish messages to that `topic_name` from your app

### Fix a topic stuck at 1 partition

1. Topics → **Edit** the topic
2. Increase `partition_count` (e.g. `1` → `6`)
3. Save — engine calls Kafka `CreatePartitions` and reloads consumers

### Recover from a failed create (500 then 409)

1. Delete the orphaned Kafka topic: `kafka-topics --delete --topic <name>`
2. Or delete via dashboard if a partial row exists
3. **Restart the engine** after code updates
4. Create again with desired `partition_count`

---

## Further reading

- [SETUP.md](../SETUP.md) — quick local test
- [consumer-guide.md](./consumer-guide.md) — publishing messages
- [architecture.md](./architecture.md) — engine internals
