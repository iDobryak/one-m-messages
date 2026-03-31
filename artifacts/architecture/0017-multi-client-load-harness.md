# 0017. Multi-Client Load Harness

## Status

Accepted as local load harness extension

## Goal

Allow one client process to launch `N` concurrent logical clients for local load tests.

## Local Contract

- `--parallel-clients N` starts `N` worker threads
- each worker gets its own generated `client_name`
- each worker maintains its own `seq_no`

## Dynamic Local Auth

For local development only, ingest accepts a special dev token that allows
client identity to be provided through `X-Client-Name`.

This is explicitly not a production auth model.

## Naming Rule

If `parallel_clients > 1`, generated names are:

- `prefix + zero_padded_index`

Example:
- prefix `c`
- `parallel_clients=3`
- generated names: `c1`, `c2`, `c3`

The final generated name must be `<= 10` chars.
