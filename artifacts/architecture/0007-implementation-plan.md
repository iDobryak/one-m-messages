# 0007. Implementation Plan

## Status

Accepted as execution plan

## Goal

Turn the architecture and MVP definition into a concrete implementation sequence with explicit artifacts.

## Scope Of This Plan

This plan covers:

- repository bootstrap
- protocol definition
- local infrastructure
- ingest service scaffold
- writer service scaffold
- test client scaffold
- observability bootstrap

## Client As A First-Class Component

The client is part of the system and must be described and implemented explicitly.

Client requirements:
- configurable `client_name`
- configurable `messages_per_second`
- configurable total message count or infinite run mode
- monotonically increasing `seq_no`
- retry handling

## Execution Steps

### Step 1. Repository Skeleton

Deliverables:
- `proto/`
- `services/`
- `clients/`
- `infra/`
- `configs/`
- `scripts/`

Acceptance:
- repository structure exists and is documented

### Step 2. Protocol Contract

Deliverables:
- `proto/ingest/v1/ingest.proto`

Acceptance:
- client and ingest agree on message format and ACK format

### Step 3. Local Infrastructure

Deliverables:
- `infra/docker-compose.yml`
- Prometheus config
- Grafana provisioning placeholders

Acceptance:
- local stack can be started as a reproducible environment

### Step 4. Ingest Service Scaffold

Deliverables:
- Python package scaffold
- config model
- gRPC service entrypoint
- metrics endpoint

Acceptance:
- process starts and exposes health and metrics

### Step 5. Writer Service Scaffold

Deliverables:
- Python package scaffold
- Kafka consumer loop placeholder
- ClickHouse writer placeholder
- metrics endpoint

Acceptance:
- process starts and exposes health and metrics

### Step 6. Test Client Scaffold

Deliverables:
- client package scaffold
- CLI flags for `client_name`, `messages_per_second`, and `total_messages`
- monotonic `seq_no`

Acceptance:
- client can generate a controlled stream

### Step 7. End-To-End Wiring

Deliverables:
- service configuration examples
- basic startup instructions

Acceptance:
- a local operator can understand what starts first and how components connect

## Artifact Rule

Each completed step should leave at least one persistent artifact in the repository.
Architecture decisions stay in `artifacts/architecture/`.
Executable scaffolding stays in source directories.
