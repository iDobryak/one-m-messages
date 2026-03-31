# 0008. Client Specification

## Status

Accepted as MVP client contract

## Goal

Define the client as an explicit system component rather than a temporary helper script.

## Responsibilities

The client must:

- identify itself as one concrete `client_name`
- produce a monotonic `seq_no`
- send messages at a configurable target rate
- optionally stop after a configured number of messages
- support retry behavior without changing the original `seq_no`

## Runtime Inputs

Required:
- `client_name`
- `messages_per_second`

Optional:
- `total_messages`
- `start_seq_no`
- `server_address`
- `auth_token`

## CLI Contract

Current scaffold CLI:

```bash
python -m clients.test_client.app \
  --client-name cli0000001 \
  --messages-per-second 1000 \
  --total-messages 10000 \
  --start-seq-no 1
```

## Behavioral Contract

### Identity

- `client_name` length must be `1..10`
- one process represents one logical client identity

### Rate Control

- `messages_per_second` must be a positive integer
- rate is a target, not a hard realtime guarantee
- implementation may move from `sleep` pacing to token-bucket pacing later

### Sequence Numbers

- `seq_no` is monotonic within one client
- retries reuse the same original `seq_no`
- client must not reset `seq_no` within one logical stream

### Retry Behavior

On transient failure:
- reconnect if needed
- retry the original message
- preserve original `seq_no`

On `OUT_OF_ORDER_SEQ` in the local MVP path:
- ingest returns `last_seq_no` and `next_seq_no`
- client may resync automatically to `next_seq_no`

On other terminal validation failure:
- log and stop or count the failure depending on mode

## Message Shape

Client payload:

```json
{
  "seq_no": 101,
  "cur_id": 11,
  "value": 7
}
```

`client_name` should be conveyed by authentication context in the target production design.
For local scaffolding it may still be logged by the client for traceability.

## MVP Client Modes

### Mode 1. Finite Send

Use for:
- smoke tests
- deterministic local checks

Inputs:
- `client_name`
- `messages_per_second`
- `total_messages`

### Mode 2. Infinite Send

Use for:
- soak tests
- rate validation

Inputs:
- `client_name`
- `messages_per_second`
- `total_messages=0`

## Metrics To Add Later

When the real transport is implemented, the client should expose:

- attempted sends
- successful ACKs
- retries
- effective send rate
- ACK latency

## Artifact Linkage

Implementation scaffold:
- `clients/test_client/app.py`

Supporting notes:
- `scripts/loadgen/README.md`
