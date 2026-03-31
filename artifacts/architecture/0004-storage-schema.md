# 0004. Storage Schema

## Storage Overview

This system uses:

- ClickHouse for raw event storage
- PostgreSQL for control-plane metadata

Raw event retention:
- `1 day`

## ClickHouse Raw Events Table

Recommended baseline:

```sql
CREATE TABLE raw_messages
(
    client_name FixedString(10),
    seq_no UInt64,
    cur_id Int32,
    value Int32,
    received_at DateTime64(6, 'UTC'),
    ingest_node_id LowCardinality(String),
    inserted_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = MergeTree
PARTITION BY toDate(received_at)
ORDER BY (client_name, seq_no, received_at)
TTL received_at + INTERVAL 1 DAY DELETE
SETTINGS index_granularity = 8192;
```

## Notes On Deduplication

ClickHouse does not behave like a classic OLTP unique-key database.
If strict duplicate suppression inside storage is required, there are two realistic approaches:

1. Store duplicates as-is and suppress them in downstream queries.
2. Use a dedup-capable engine or insert strategy, while accepting operational complexity.

For the pseudo-service stage, recommended policy:
- persist raw events
- consider `(client_name, seq_no)` the logical event key
- treat duplicate detection as an operational metric and validation concern

## Query Patterns

Expected operational queries:
- events for client over a time window
- recent ingest volume by client
- spot-check by `seq_no`

Examples:

```sql
SELECT *
FROM raw_messages
WHERE client_name = 'cli0000001'
  AND received_at >= now() - INTERVAL 5 MINUTE
ORDER BY seq_no
LIMIT 1000;
```

```sql
SELECT
  client_name,
  count() AS messages
FROM raw_messages
WHERE received_at >= now() - INTERVAL 1 MINUTE
GROUP BY client_name
ORDER BY messages DESC
LIMIT 100;
```

## PostgreSQL Control-Plane Schema

```sql
CREATE TABLE clients (
    client_name VARCHAR(10) PRIMARY KEY,
    auth_subject TEXT NOT NULL,
    auth_hash TEXT,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    max_inflight INTEGER,
    max_rate_per_sec INTEGER,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

Optional table for client runtime policy:

```sql
CREATE TABLE client_runtime_policy (
    client_name VARCHAR(10) PRIMARY KEY REFERENCES clients(client_name),
    strict_seq_check BOOLEAN NOT NULL DEFAULT TRUE,
    reject_on_gap BOOLEAN NOT NULL DEFAULT FALSE,
    notes TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

## Retention Notes

At `200,000 msg/sec`, raw volume becomes massive very quickly.
The `1 day` retention policy must be treated as a hard operational boundary.

Operational implications:
- daily storage growth must be tracked
- compression ratio must be validated by benchmark
- disk headroom alerts are mandatory
