# 0005. Deployment Blueprint

## Goal

Provide a first production-grade topology for a pseudo-service that:

- accepts and durably acknowledges client messages
- stores raw events for 1 day
- emits observability metrics
- does not compute business aggregates

## Baseline Topology

```text
Internet / Private Network
  |
  v
[2 x Load Balancer]
  |
  v
[6 x Ingest Gateway Nodes]
  |
  v
[3-5 x Kafka Brokers]
  |
  v
[4 x Writer Nodes]
  |
  v
[3 x ClickHouse Nodes]

Observability:
[Prometheus x2]
[Grafana x2]
[Alertmanager x2]

Control plane:
[PostgreSQL primary + standby]
```

## Node Roles

### Load Balancer

- active/active if infrastructure supports it
- TCP or HTTP/2 aware balancing
- idle timeout tuned for long-lived streams

### Ingest Gateway Nodes

Recommended per node:
- 8 to 16 vCPU
- 16 to 32 GB RAM
- fast network

Runtime model:
- Python service
- multiple worker processes
- `uvloop`
- one Kafka producer instance per worker

### Kafka Brokers

Recommended baseline:
- replication factor `3`
- `min.insync.replicas=2`
- SSD-backed storage

Topic baseline:
- `ingest.events`: `256` partitions to start
- revisit after real client cardinality and key skew are measured

### Writer Nodes

Recommended per node:
- 8 vCPU
- 16 to 32 GB RAM

Runtime model:
- consumer group workers
- bounded batch concurrency
- ClickHouse batch inserts

### ClickHouse Nodes

Recommended baseline:
- 3 nodes
- local SSD or NVMe
- replication according to cluster setup

Important:
- benchmark compression and insert rate before committing to final disk sizing

## Scaling Strategy

Horizontal scale triggers:

- scale `ingest-gateway` when CPU, open streams, or publish latency rise
- scale `writer` when Kafka lag grows
- scale Kafka partitions only with explicit repartition planning
- scale ClickHouse disk and nodes based on measured daily footprint

## Failure Scenarios

### Ingest Node Failure

Effect:
- client reconnects through load balancer
- no acknowledged messages are lost

### Writer Failure

Effect:
- Kafka retains data
- lag increases temporarily
- consumer group rebalances

### ClickHouse Degradation

Effect:
- writer lag increases
- backlog accumulates in Kafka
- system remains durable until Kafka retention or capacity becomes critical

### Kafka Broker Failure

Effect:
- cluster remains available if ISR policy is satisfied
- no acknowledged data loss under the replication assumptions

## SLO-Oriented Metrics

Track at minimum:

- ingress accepted msg/sec
- ACK latency p50/p95/p99
- Kafka produce latency
- Kafka consumer lag
- writer insert latency
- ClickHouse insert error rate
- disk usage and retention execution

## Deployment Phases

### Phase 1. Pseudo-Service

Scope:
- real ingest service
- real Kafka
- real ClickHouse
- real Prometheus metrics
- no archive tier
- no business aggregations

### Phase 2. Load Validation

Scope:
- synthetic clients
- soak test for sustained throughput
- sizing correction
- partition skew validation

### Phase 3. Hardening

Scope:
- rolling deployment strategy
- disaster recovery procedure
- certificate or token rotation
- automated alert tuning
