# Architecture Artifacts Index

This directory stores architecture artifacts for the `one_m_messages` system.
Each document is versionable and intended to be updated incrementally as decisions change.

## Documents

1. [0001-system-scope-and-decisions.md](./0001-system-scope-and-decisions.md)
   - Scope, assumptions, constraints, and accepted architectural decisions.
2. [0002-service-catalog.md](./0002-service-catalog.md)
   - Service list, responsibilities, runtime behavior, and boundaries.
3. [0003-contracts.md](./0003-contracts.md)
   - External and internal contracts, delivery semantics, and API surface.
4. [0004-storage-schema.md](./0004-storage-schema.md)
   - ClickHouse and PostgreSQL schemas, retention rules, and indexing strategy.
5. [0005-deployment-blueprint.md](./0005-deployment-blueprint.md)
   - Deployment topology, sizing baseline, HA model, and scaling notes.
6. [0006-pseudo-service-mvp.md](./0006-pseudo-service-mvp.md)
   - First implementation slice, local stack, service boundaries, and acceptance criteria.
7. [0007-implementation-plan.md](./0007-implementation-plan.md)
   - Execution order, deliverables, and client-first implementation notes.
8. [0008-client-spec.md](./0008-client-spec.md)
   - Client behavior, CLI contract, pacing, and retry expectations.
9. [0009-pseudo-clickhouse-spec.md](./0009-pseudo-clickhouse-spec.md)
   - Temporary sink API and observability contract for local development.
10. [0010-writer-sink-step.md](./0010-writer-sink-step.md)
   - Current live increment for writer-to-sink integration before Kafka consumption.
11. [0011-local-http-transport-step.md](./0011-local-http-transport-step.md)
   - Temporary end-to-end local path through HTTP ingest and Redpanda REST.
12. [0012-observability-bootstrap.md](./0012-observability-bootstrap.md)
   - Client metrics, richer writer metrics, and Grafana provisioning baseline.
13. [0013-local-runbook-step.md](./0013-local-runbook-step.md)
   - Makefile and README for repeatable local startup and smoke checks.
14. [0014-topic-bootstrap-step.md](./0014-topic-bootstrap-step.md)
   - Local broker bootstrap to ensure the ingest topic exists before smoke tests.
15. [0015-client-seq-resync-step.md](./0015-client-seq-resync-step.md)
   - Local recovery path for automatic sequence resync after 409 conflicts.
16. [0016-client-max-speed-step.md](./0016-client-max-speed-step.md)
   - Max-speed client mode with no pacing sleep and reduced logging overhead.
17. [0017-multi-client-load-harness.md](./0017-multi-client-load-harness.md)
   - Parallel local clients with generated names and dev-only dynamic auth support.
18. [0018-total-rate-load-control.md](./0018-total-rate-load-control.md)
   - Total request rate budget distributed across parallel logical clients.
19. [0019-client-keepalive-optimization.md](./0019-client-keepalive-optimization.md)
   - Persistent HTTP connection per worker for higher local throughput.
20. [0021-throughput-benchmark-plan.md](./0021-throughput-benchmark-plan.md)
   - End-to-end and link-level throughput checks, starting with direct Pandaproxy benchmarking.

## Update Policy

- Create a new revision inside the same document when requirements change.
- Keep accepted decisions in `0001`.
- Keep schemas and contracts in separate files to make future implementation easier.
- Do not remove historical rationale without replacing it with a newer decision.
