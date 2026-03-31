# 0016. Client Max Speed Step

## Status

Accepted as local load-generation optimization

## Goal

Allow the test client to send messages as fast as possible without pacing sleeps on the hot path.

## Behavior

- `--max-speed` disables sleep-based pacing
- `--log-every` controls progress logging frequency
- default smoke commands use sparse logging to avoid stdout becoming the bottleneck

## Scope

This is a local load harness optimization.
Production-grade clients would need stronger concurrency and connection management.
