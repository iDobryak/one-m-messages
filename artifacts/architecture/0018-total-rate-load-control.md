# 0018. Total Rate Load Control

## Status

Accepted as local load control extension

## Goal

Allow a total target request rate across all logical clients, instead of specifying only a per-client rate.

## Contract

- `--messages-per-second` means per-client rate
- `--total-rate` means total rate across all logical clients
- `--max-speed` cannot be combined with `--total-rate`
- `--messages-per-second` cannot be combined with `--total-rate`

## Distribution Rule

If `total_rate` is not divisible by `parallel_clients`, the remainder is distributed across the first clients.

Example:
- `parallel_clients = 3`
- `total_rate = 10`
- assigned rates: `4`, `3`, `3`
