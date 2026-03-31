# 0009. Pseudo ClickHouse Specification

## Status

Accepted as temporary local sink

## Goal

Provide a drop-in local sink for the MVP when real ClickHouse is unavailable.

The pseudo sink must:

- accept insert requests from `writer`
- validate payload shape at a basic level
- expose operational metrics
- not persist any messages
- forget accepted data immediately after accounting

## Intended Use

This component exists only for:

- local development
- contract debugging
- writer integration testing
- observability development

It is not a storage layer.

## API Contract

### `POST /insert`

Accepted body:

```json
{
  "rows": [
    {
      "client_name": "cli0000001",
      "seq_no": 1,
      "cur_id": 100,
      "value": 42,
      "received_at": "2026-03-31T08:15:30.000000Z",
      "ingest_node_id": "ing-local-01"
    }
  ]
}
```

Response:

```json
{
  "status": "ok",
  "accepted_rows": 1
}
```

Behavior:
- accepts a batch
- updates metrics
- discards rows

### `GET /metrics`

Prometheus text exposition.

### `GET /healthz`

Simple liveness response.

## Metrics Contract

Required metrics:

- `pseudo_clickhouse_requests_total{status}`
- `pseudo_clickhouse_rows_total`
- `pseudo_clickhouse_rows_per_client_total{client_name}`
- `pseudo_clickhouse_batch_size`
- `pseudo_clickhouse_insert_latency_seconds`
- `pseudo_clickhouse_avg_value`
- `pseudo_clickhouse_avg_value_per_client{client_name}`
- `pseudo_clickhouse_invalid_requests_total{reason}`

## Replacement Rule

When real ClickHouse is introduced, the `writer` contract should stay the same at the batch level where practical.
Only sink implementation and deployment wiring should change.
