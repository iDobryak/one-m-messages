# 0014. Topic Bootstrap Step

## Status

Accepted as local broker bootstrap fix

## Goal

Ensure the local Redpanda topic `ingest.events` exists before ingest and writer start using it.

## Why

Without explicit topic bootstrap, local smoke tests may fail with broker timeout or `503` on ingest.

## Local Solution

Use a one-shot `topic-init` service in docker-compose that runs:

- wait for broker readiness
- `rpk topic create ingest.events`

## Scope

This is a local environment fix.
It does not change the target production architecture.
