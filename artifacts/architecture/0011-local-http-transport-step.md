# 0011. Local HTTP Transport Step

## Status

Accepted as temporary local integration path

## Goal

Provide a real end-to-end local pipeline without external Python dependencies for gRPC or native Kafka clients.

## Temporary Local Path

```text
test-client
  -> ingest-gateway HTTP /ingest
  -> Redpanda Pandaproxy REST
  -> writer REST consumer
  -> pseudo-clickhouse /insert
```

## Why This Exists

- local environment is constrained
- we want a live pipeline now
- the target production architecture still remains `gRPC + Kafka protocol clients`

## Replacement Rule

Later replacements:
- client HTTP transport -> gRPC streaming
- ingest HTTP publish path -> native Kafka producer
- writer REST consumer -> native Kafka consumer

Sink batch contract is intentionally preserved.
