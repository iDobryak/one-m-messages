# 0002. Service Catalog

## Service List

1. `edge-lb`
2. `ingest-gateway`
3. `event-bus`
4. `writer`
5. `storage-clickhouse`
6. `control-plane`
7. `observability`

## 1. edge-lb

Purpose:
- accept external client traffic
- distribute connections across ingest nodes

Responsibilities:
- TCP or HTTP/2 load balancing
- health checks
- connection draining during rolling updates

Non-responsibilities:
- message validation
- authentication logic
- persistence

## 2. ingest-gateway

Purpose:
- terminate client protocol
- authenticate client
- validate payload
- enrich with server fields
- publish to Kafka
- emit ingress metrics

Input:
- client stream of `(seq_no, cur_id, value)`

Output:
- events to Kafka topic `ingest.events`
- Prometheus metrics

Responsibilities:
- map auth context to `client_name`
- validate numeric ranges
- enforce per-client flow control
- attach `received_at`
- publish with key `client_name`
- return ACK only after Kafka commit

Operational metrics:
- total accepted messages
- total rejected messages
- per-client accepted rate
- ingest latency
- Kafka publish latency
- number of open streams
- backpressure activations

Scaling model:
- stateless
- horizontal scale
- multiple worker processes per node

## 3. event-bus

Implementation:
- Kafka or Redpanda cluster

Purpose:
- durable ordered event log
- decouple ingress from storage

Responsibilities:
- durable replicated persistence
- per-partition ordering
- backlog buffering during sink degradation

Topics:
- `ingest.events`
- `ingest.retry`
- `ingest.dlq`

## 4. writer

Purpose:
- consume event batches from Kafka
- perform batch inserts into ClickHouse
- emit sink and lag metrics

Responsibilities:
- batch reads from Kafka
- map payload to storage row format
- insert batches into ClickHouse
- commit consumer offset only after successful insert
- route malformed events to DLQ if needed

Operational metrics:
- consumer lag
- batch size
- insert latency
- insert errors
- retries
- rows persisted per second

Scaling model:
- consumer group horizontal scale
- bounded concurrency per partition consumer

## 5. storage-clickhouse

Purpose:
- keep raw events for one day
- support operational investigations and short-range queries

Responsibilities:
- high-throughput ingestion
- TTL-based retention
- fast filters by client and time window

Non-responsibilities:
- long-term archive
- business aggregation pipeline

## 6. control-plane

Purpose:
- maintain client registry and runtime limits

Recommended backing store:
- PostgreSQL

Responsibilities:
- client registration
- auth secret or certificate metadata
- client state
- quota and rate-limit config

Data examples:
- `client_name`
- auth material hash
- enabled flag
- optional per-client limits

## 7. observability

Components:
- Prometheus
- Grafana
- Alertmanager

Purpose:
- collect technical metrics
- alert on durability or capacity risks

Core dashboards:
- ingress throughput
- per-client throughput distribution
- Kafka broker health
- consumer lag
- ClickHouse insert latency
- storage growth and TTL behavior

Core alerts:
- ACK latency above SLO
- Kafka ISR shrink
- sustained consumer lag growth
- ClickHouse insert failures
- disk pressure
