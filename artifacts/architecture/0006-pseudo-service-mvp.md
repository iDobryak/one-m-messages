# 0006. Pseudo-Service MVP

## Status

Accepted as implementation baseline

## Goal

Define the first implementation slice that is realistic to build and validate before full production hardening.

The MVP must:

- accept client messages
- durably acknowledge accepted messages
- send accepted raw events to a sink interface
- emit operational metrics
- avoid business aggregation logic

## MVP Scope

Included:
- one ingest API service in Python
- one writer service in Python
- Kafka or Redpanda as durable event bus
- pseudo ClickHouse as temporary raw event sink
- Prometheus-compatible metrics endpoint
- client registry in PostgreSQL or static config file for the first iteration

Excluded:
- archive tier
- cross-region replication
- autoscaling
- advanced DLQ replay tooling
- operator UI
- business analytics

## MVP Service Set

1. `ingest-gateway`
2. `writer`
3. `test-client`
4. `redpanda` or `kafka`
5. `pseudo-clickhouse`
6. `prometheus`
7. `grafana`
8. `postgresql` or static client config

## 1. ingest-gateway

### Purpose

Receive client messages, validate them, publish them durably to Kafka, and expose metrics.

### Proposed Stack

- Python `3.12+`
- `grpcio`
- `grpc.aio`
- `uvloop`
- `confluent-kafka`
- `prometheus_client`
- `pydantic` only for config, not per-message runtime parsing

### Runtime Behavior

For each incoming message:

1. authenticate client
2. map auth principal to `client_name`
3. validate `seq_no`, `cur_id`, `value`
4. attach `received_at`
5. publish to `ingest.events` with key `client_name`
6. wait for durable broker ack
7. return positive ACK to client

### Metrics

- `ingest_messages_total{client_name,status}`
- `ingest_ack_latency_seconds`
- `ingest_publish_latency_seconds`
- `ingest_validation_failures_total{reason}`
- `ingest_open_streams`
- `ingest_backpressure_total`

### Notes

- Ingest must stay stateless.
- No direct writes to ClickHouse from ingest.
- No ORM.

## 2. writer

### Purpose

Consume events from Kafka and write them to the sink in batches.

### Proposed Stack

- Python `3.12+`
- `confluent-kafka`
- HTTP client to sink API
- `prometheus_client`

### Runtime Behavior

1. read batch from `ingest.events`
2. transform records into ClickHouse insert rows
3. insert batch
4. commit Kafka offsets after successful insert
5. expose metrics

### Metrics

- `writer_batches_total{status}`
- `writer_rows_persisted_total`
- `writer_insert_latency_seconds`
- `writer_consumer_lag`
- `writer_retries_total`
- `writer_batch_size`

### Notes

- Retry on transient sink errors.
- Poison messages go to `ingest.dlq` only if the event is malformed beyond retry.

## 3. Broker Choice For MVP

Preferred:
- `Redpanda` for easier local development

Equivalent production-capable option:
- `Kafka`

Why Redpanda for MVP:
- simpler local bootstrap
- Kafka API compatibility
- good enough for pseudo-service phase

## 4. Client Registry For MVP

Two valid options:

Option A:
- static config file with known test clients

Option B:
- PostgreSQL-backed `clients` table

Recommendation:
- start with static config file for local MVP
- switch to PostgreSQL-backed registry when moving toward multi-node integration

## 5. Minimal Data Flow

```text
Test Client
  -> ingest-gateway
  -> ingest.events
  -> writer
  -> pseudo-clickhouse /insert

Metrics:
ingest-gateway, writer, Redpanda, pseudo-clickhouse
  -> Prometheus
  -> Grafana
```

## 6. MVP Contracts

### Client Message

```json
{
  "seq_no": 1,
  "cur_id": 100,
  "value": 42
}
```

### Internal Event

```json
{
  "client_name": "cli0000001",
  "seq_no": 1,
  "cur_id": 100,
  "value": 42,
  "received_at": "2026-03-31T08:15:30.000000Z",
  "ingest_node_id": "ing-local-01"
}
```

## 7. Minimal Table Set

Pseudo sink:
- accepts `raw_messages`-shaped batches and discards them

Optional PostgreSQL:
- `clients`

## 8. Local Docker Compose Blueprint

Containers:

1. `redpanda`
2. `pseudo-clickhouse`
3. `prometheus`
4. `grafana`
5. `ingest-gateway`
6. `writer`

Optional:
7. `postgresql`

## 9. Suggested Repository Layout

```text
one_m_messages/
  artifacts/
    architecture/
  proto/
    ingest/v1/ingest.proto
  services/
    ingest_gateway/
    writer/
  infra/
    docker-compose.yml
    prometheus/
    grafana/
  configs/
    clients.example.yaml
  scripts/
    loadgen/
```

## 10. MVP Non-Goals

The MVP is not expected to prove final production sizing.
It is expected to prove:

- contract correctness
- durability boundary
- basic operational metrics
- end-to-end persistence path
- local reproducibility

## 11. MVP Acceptance Criteria

1. A test client can stream messages with valid `seq_no`.
2. Ingest returns ACK only after broker confirmation.
3. Writer persists rows into ClickHouse.
4. Pseudo-clickhouse accepts rows and updates sink metrics.
5. Prometheus can scrape ingest, writer, and pseudo-clickhouse metrics.
6. Grafana can visualize at least:
   - ingress rate
   - ack latency
   - accepted sink rows rate
   - writer lag
7. Real ClickHouse can later replace pseudo-clickhouse without changing the upstream contract.

## 12. Increment Plan After MVP

### Step 1. Local End-to-End

- implement proto
- implement ingest service
- implement writer
- stand up local infra

### Step 2. Load Harness

- build synthetic client generator
- validate ordering assumptions
- measure durable ACK latency

### Step 3. Hardening

- replace static client config with PostgreSQL registry
- add DLQ tooling
- add stricter backpressure controls
- add deployment automation

## 13. Artifact Policy

Any change to MVP scope must update this document instead of being kept only in chat.
Implementation milestones should reference this artifact in commit messages or task notes.
