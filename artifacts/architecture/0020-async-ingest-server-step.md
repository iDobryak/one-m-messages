# 0020. Async Ingest Server Step

## Status

Accepted as local ingest performance optimization

## Goal

Replace the thread-per-request HTTP server in `ingest-gateway` with an asyncio-based server while keeping the same local HTTP contract.

## Why

The previous local ingest implementation used `ThreadingHTTPServer`, which becomes a bottleneck under many concurrent keep-alive clients.

## Scope

- same endpoints: `/ingest`, `/healthz`, `/metrics`
- same auth and validation logic
- same response contract
- lower server-side concurrency overhead
