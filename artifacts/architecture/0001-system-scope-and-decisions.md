# 0001. System Scope And Decisions

## Status

Accepted

## Problem Statement

We need a Python-based system where many clients send up to `200,000 messages/sec` in total toward the server side.
Each client has an identifier up to `10` characters long.
Each message carries only:

- `cur_id: INT`
- `value: INT`
- `seq_no: BIGINT`

The server side must attach:

- `client_name`
- `received_at`

Messages must be durably accepted, stored for `1 day`, and exposed through operational observability metrics.

## Accepted Constraints

- Language for application services: `Python`
- Durable storage for raw events: `ClickHouse`
- Retention for raw events: `1 day`
- Strict reliability is required
- Ordering is desirable and is implemented per client
- Business aggregations are not required
- Operational metrics are required

## Clarification On "Aggregates"

The system will not build business aggregates or analytical rollups over message contents.
The system will expose only operational metrics for observability, for example:

- accepted messages per second
- rejected messages per second
- average and percentile ingest latency
- messages per client
- average message rate per client
- consumer lag
- sink write latency

## High-Level Architecture

```text
Clients
  -> Load Balancer
  -> Ingest Gateway Pool
  -> Kafka / Redpanda
  -> Writer Pool
  -> ClickHouse

Observability:
Ingest Gateway / Writer / Brokers / ClickHouse
  -> Prometheus
  -> Grafana / Alertmanager
```

## Core Decisions

### D1. Durable Ack Boundary

Client ACK is returned only after the message has been durably committed into Kafka with replication.

Reason:
- this is the only practical way to claim strict reliability on the hot path

### D2. Ordering Model

Ordering is guaranteed only within a single client stream.

Implementation:
- Kafka partition key is `client_name`
- all messages of one client go to the same partition

Reason:
- global ordering would destroy horizontal scalability

### D3. Idempotency Key

`seq_no` is part of the client protocol and is required to support:

- retry safety
- per-client ordering validation
- duplicate detection

### D4. Storage Model

Raw events are stored in ClickHouse for `1 day`.

Reason:
- write throughput
- efficient time-based retention
- practical storage model for sustained event rates

### D5. Python Scope

Python is used only for network handling, validation, Kafka publishing, Kafka consuming, metric emission, and ClickHouse batch writes.

Explicitly avoided on the hot path:
- ORM usage
- synchronous blocking database logic
- per-message expensive transformations

## Reliability Model

Delivery semantics:

- client to ingest: `at-least-once`
- Kafka to writer: `at-least-once`
- sink persistence: idempotent by `(client_name, seq_no)` policy

Implication:
- duplicates are possible in transit
- persisted duplicates must be detectable and suppressible at query or ingestion policy level

## Open Risks

1. Sustained `200k/sec` for long periods produces very large daily volumes.
2. If clients violate monotonic `seq_no`, ordering guarantees degrade.
3. ClickHouse is excellent for ingestion, but deduplication policy must be explicitly designed.
4. Python service tuning must be validated under realistic load before production.
