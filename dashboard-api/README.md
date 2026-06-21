# Dashboard API

This service provides a minimal FastAPI dashboard that consumes taxi update and alert events from Kafka.

## What it does

- consumes `dashboard_taxi_updates` and `dashboard_alerts`
- keeps only the latest taxi snapshot in memory
- computes dashboard aggregate state every 5 seconds from the latest taxi values
- exposes a simple HTML dashboard page and JSON endpoints

## Available endpoints

- `GET /` — simple HTML taxi dashboard
- `GET /api/taxis` — latest taxi data list
- `GET /api/stats` — current aggregate statistics
- `GET /api/alerts` — recent alert events

## Run locally via Docker Compose

The root project `docker compose up -d --build` starts this service as `dashboard-api`.

## Notes

- This implementation is intentionally minimal: it stores state in memory only.
- Future enhancements may add persistence, history, and richer alert handling.
