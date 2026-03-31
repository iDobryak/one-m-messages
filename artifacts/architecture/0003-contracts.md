# 0003. Contracts

## External Client Contract

Recommended transport:
- `gRPC client streaming`

Fallback transport:
- `HTTP/2` batch ingest

## Recommended Proto Contract

```proto
syntax = "proto3";

package ingest.v1;

message ClientMessage {
  uint64 seq_no = 1;
  int32 cur_id = 2;
  int32 value = 3;
}

message Ack {
  uint64 seq_no = 1;
  string status = 2;
  string error_code = 3;
  string server_time = 4;
}

service IngestService {
  rpc StreamMessages(stream ClientMessage) returns (stream Ack);
}
```

## Auth Contract

`client_name` is not trusted from request body.
It is derived from one of:

- mTLS client certificate subject
- API token claims
- signed metadata header

Canonical rule:
- one authenticated principal maps to exactly one `client_name`

## Validation Rules

- `client_name`: string length `1..10`
- `seq_no`: unsigned monotonic integer per client
- `cur_id`: signed 32-bit integer
- `value`: signed 32-bit integer

Reject conditions:
- missing or invalid auth
- malformed payload
- non-monotonic `seq_no`, if strict ordering validation is enabled
- internal overload or broker unavailable

## ACK Semantics

Positive ACK means:
- message was validated
- message was durably written to Kafka
- replication requirements were satisfied

Positive ACK does not mean:
- message is already in ClickHouse

Negative ACK means:
- client must retry according to retry policy

## Retry Contract

Client retry behavior:
- retry on timeout
- retry on explicit retryable error
- do not mutate original `seq_no`

Server expectations:
- duplicate retries are possible
- dedupe must rely on `(client_name, seq_no)`

## Internal Event Contract

Event serialized into Kafka:

```json
{
  "client_name": "cli0000001",
  "seq_no": 42,
  "cur_id": 1001,
  "value": 777,
  "received_at": "2026-03-31T07:00:00.123456Z",
  "ingest_node_id": "ing-03"
}
```

Kafka key:
```text
client_name
```

Kafka headers, recommended:
- `schema_version`
- `trace_id`
- `auth_subject`

## Topic Contract

### `ingest.events`

Main durable topic for accepted events.

### `ingest.retry`

Optional retry topic for transient sink failures if delayed retries are needed outside the main consumer loop.

### `ingest.dlq`

Dead-letter topic for poison messages or invariant violations.

## Metrics Contract

Each service exports Prometheus metrics.

Required examples:

Ingest:
- `ingest_messages_total{client_name,status}`
- `ingest_ack_latency_seconds`
- `ingest_publish_latency_seconds`
- `ingest_open_streams`
- `ingest_backpressure_total`

Writer:
- `writer_batches_total{status}`
- `writer_rows_persisted_total`
- `writer_insert_latency_seconds`
- `writer_consumer_lag`
- `writer_retry_total`

ClickHouse exporter:
- storage disk usage
- active parts
- insert exceptions

## Error Codes

Suggested error families:
- `AUTH_FAILED`
- `INVALID_PAYLOAD`
- `OUT_OF_ORDER_SEQ`
- `OVERLOADED`
- `BROKER_UNAVAILABLE`
- `INTERNAL_ERROR`
