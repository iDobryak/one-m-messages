# 0010. Writer To Pseudo Sink Step

## Status

Accepted as current implementation increment

## Goal

Make the writer capable of sending batched rows into `pseudo-clickhouse` before Kafka consumption is implemented.

## Rationale

The project needs a live and testable sink path now.
Kafka consumer logic can be added later without changing the sink batch contract.

## Current Writer Modes

### Mode 1. Demo Source

The writer generates synthetic rows internally and sends them to `pseudo-clickhouse`.

Use for:
- validating sink API
- validating sink metrics
- validating writer metrics
- smoke testing docker-compose stack

### Mode 2. Kafka Consumer

Planned later.

Use for:
- real end-to-end flow from ingest to sink

## Demo Source Contract

Environment variables:

- `WRITER_SOURCE=demo`
- `WRITER_DEMO_CLIENT_NAME`
- `WRITER_DEMO_BATCH_SIZE`
- `WRITER_DEMO_INTERVAL_SEC`
- `WRITER_DEMO_START_SEQ_NO`

Behavior:
- generate rows with valid shape
- send batch to `/insert`
- expose writer metrics

## Replacement Rule

When Kafka consumption is implemented, only the row source changes.
The sink payload contract remains the same.
