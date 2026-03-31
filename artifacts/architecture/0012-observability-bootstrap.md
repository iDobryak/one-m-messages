# 0012. Observability Bootstrap

## Status

Accepted as local observability baseline

## Goal

Make the local stack immediately inspectable without manual Grafana setup.

## Included

- client-side metrics endpoint
- richer writer metrics, including per-client rows
- Grafana datasource provisioning
- Grafana dashboard provisioning

## Intent

This step does not change the core data path.
It makes the current path measurable and debuggable.
