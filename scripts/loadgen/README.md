# Load Generator Notes

The current local load generator uses HTTP against `ingest-gateway`:

```bash
python -m clients.test_client.app \
  --client-name cli0000001 \
  --auth-token <single-client-token> \
  --server-url http://localhost:8080/ingest \
  --messages-per-second 1000 \
  --total-messages 10000
```

Planned follow-up:
- replace HTTP transport with gRPC streaming
- add richer retry handling
- add latency measurements

## Direct Pandaproxy Benchmark

Use the direct benchmark when you want to measure the REST publish path without
`ingest-gateway` in the middle.

Example:

```bash
python3 scripts/loadgen/pandaproxy_bench.py \
  --pandaproxy-url http://localhost:8082 \
  --parallel-clients 20 \
  --total-rate 500 \
  --total-messages 5000 \
  --progress-interval-seconds 2
```

The result can be compared against end-to-end ingest throughput:

- if direct Pandaproxy throughput is much higher, the bottleneck is before or inside `ingest-gateway`
- if direct Pandaproxy throughput is close to end-to-end ingest throughput, the REST publish path is already the main limiter
