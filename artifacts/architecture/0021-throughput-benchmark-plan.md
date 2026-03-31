# 0021. Throughput Benchmark Plan

## Status

Accepted as local benchmarking guide

## Data Flow

```text
load client(s)
  -> ingest-gateway
  -> Redpanda Pandaproxy
  -> Redpanda topic ingest.events
  -> writer
  -> pseudo-clickhouse
```

Metrics flow:

```text
client / ingest-gateway / writer / pseudo-clickhouse
  -> Prometheus
  -> Grafana
```

## Goal

Measure throughput limits not only for the whole chain, but also for individual links.

## Benchmark Order

1. End-to-end benchmark through `ingest-gateway`
2. Direct publish benchmark against `Pandaproxy`
3. Writer-to-sink benchmark
4. Direct sink benchmark

## Link-Level Questions

### 1. client -> ingest-gateway

Measure:

- accepted messages per second
- ack latency
- open ingest streams
- publish queue depth

Saturation signs:

- `accepted/sec` stops scaling
- `ingest_ack_latency_seconds` rises
- `ingest_publish_queue_depth` rises

### 2. ingest-gateway -> Pandaproxy

Measure:

- broker publish latency
- publish queue depth
- publish batch size
- direct Pandaproxy publish throughput

Saturation signs:

- `ingest_publish_latency_seconds` rises
- `ingest_publish_queue_depth` rises
- direct Pandaproxy benchmark reaches a ceiling close to end-to-end ingest throughput

### 3. writer -> pseudo-clickhouse

Measure:

- `writer_batch_size`
- `writer_insert_latency_seconds`
- `writer_consumer_lag`
- `pseudo_clickhouse_batch_size`

Saturation signs:

- `writer_consumer_lag` rises
- insert latency rises

### 4. pseudo-clickhouse

Measure:

- direct `/insert` rows per second
- insert latency
- accepted batch size

## First Dedicated Benchmark

The first isolated benchmark is a direct producer against `Pandaproxy`.

Purpose:

- remove `ingest-gateway` from the path
- measure the throughput ceiling of the REST produce path itself
- compare direct Pandaproxy throughput against end-to-end ingest throughput

Interpretation:

- if direct Pandaproxy throughput is much higher than end-to-end ingest throughput, the bottleneck is before or inside `ingest-gateway`
- if both ceilings are close, the main bottleneck is already in the REST publish path
