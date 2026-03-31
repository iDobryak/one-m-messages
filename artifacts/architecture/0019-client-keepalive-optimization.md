# 0019. Client Keepalive Optimization

## Status

Accepted as local client hot-path optimization

## Goal

Reduce per-request overhead by reusing one HTTP connection per worker instead of opening a new connection for every message.

## Why

The previous local client path used `urllib.request.urlopen` for every message, causing:

- repeated TCP connection setup
- excess socket churn
- lower throughput under high concurrency

## Local Change

- each worker owns one persistent HTTP connection
- the connection is recreated only on transport errors
- the application-level request contract is unchanged
