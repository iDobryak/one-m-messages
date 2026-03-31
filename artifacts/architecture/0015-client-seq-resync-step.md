# 0015. Client Seq Resync Step

## Status

Accepted as local client recovery behavior

## Goal

Allow the local test client to recover automatically from `409 OUT_OF_ORDER_SEQ`.

## Contract Change

When ingest rejects a message with `OUT_OF_ORDER_SEQ`, it returns:

- `last_seq_no`
- `next_seq_no`

The client uses this hint and continues from `next_seq_no`.

## Scope

This behavior is intended for the local test client and load harness.
It is not a substitute for proper durable client-side sequence state in production.
