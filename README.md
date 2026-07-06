# BD26 Project T3 B: Real-Time Taxi Monitoring

## Overview
This project implements a streaming pipeline for taxi trajectory data using Kafka, Flink, Redis, and a FastAPI dashboard.

The system ingests taxi logs, computes per-taxi metrics (speed, average speed, overall distance), and serves a live dashboard with map updates and alerts.

## Architecture
- `kafka-producer`: reads trajectory files and publishes raw taxi positions to Kafka (`taxi_location`)
- `flink-job`: consumes `taxi_location`, computes metrics/alerts, publishes:
  - `dashboard_taxi_updates`
  - `dashboard_alerts`
- `dashboard-api`: consumes dashboard topics and serves:
  - HTML dashboard
  - JSON endpoints
  - SSE stream endpoint for live snapshots
- `redis`: optional state store used by the streaming components

## Prerequisites
- Docker + Docker Compose
- Taxi dataset available locally (not included in the repository)

## Quick Start
1. Clone the repository and enter it:
```bash
git clone <your-repo-url>
cd bd26_project_t3_b
```

2. Place the taxi logs under `taxi_log/`.

3. Start all services:
```bash
docker compose up -d --build
```

4. Verify Kafka topic initialization:
```bash
docker logs -f kafka-init
```

5. Submit the Flink job:
```bash
docker exec flink-jobmanager flink run -d -py /opt/flink-job/job.py
```

6. Verify the Flink job is running:
```bash
docker exec flink-jobmanager flink list
```

7. Open the dashboard:
- http://localhost:8000

## Dashboard API Endpoints
- `GET /` dashboard HTML page
- `GET /api/stream/dashboard` SSE stream of dashboard snapshots
- `GET /api/taxis` latest taxi snapshots (not used by the dashboard)
- `GET /api/taxis/{taxi_id}` latest snapshot for one taxi (404 if missing)
- `GET /api/stats` aggregate stats (not used by the dashboard)
- `GET /api/alerts` latest alert window (not used by the dashboard)

## Useful Commands

### View producer logs
```bash
docker logs -f producer
```

### View dashboard API logs
```bash
docker logs -f dashboard-api
```

### View Flink TaskManager logs
```bash
docker logs -f flink-taskmanager
```

### Read Kafka messages from `taxi_location`
```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic taxi_location \
  --from-beginning
```

### Restart producer (if Kafka was not ready at startup)
```bash
docker compose restart producer
```

### Inspect Redis (optional)
```bash
docker exec -it redis redis-cli
KEYS *
HGETALL 2932
```

## Troubleshooting
- If producer logs show connection errors, wait for Kafka and restart producer.
- If the dashboard does not update, check `dashboard-api` logs and Flink TaskManager logs.
- If no pipeline data appears, confirm the Flink job is running and inspect the Kafka topic.

## Dashboard Ideas

### Map

Important Features:
- show all taxis as dots
- option to show subsets (for example speeding taxis only)
- option to focus on an individual taxi

Additional Ideas:
- show route/history for a selected taxi
- show a density map (live or historic with a time slider)
- add better zoom/windowing controls
- show speed heatmap for high traffic zones
- add legend and scale

### Alerts

Important Features:
- pop-up alerts for speeding and leave-area events
- visible alert history

Additional Ideas:
- color taxis with active alerts directly on the map
- special alerting for repeated offenses

### Statistics

#### Additional Features
* statistics per taxi (maybe combine with map: select one taxi and show the statistics and the location on the map)
  * also show history of alerts for the selected taxi (store alerts in redis)
  * select either in the list or on the map

Additional Ideas:
- per-taxi statistics in the detail panel
- alert history for selected taxi
- linked selection from list and map

### Further
* add search bars
* show how delayed the current data is
* sort taxi list by different features and use color map on the taxi points on the map accordingly (for example sort by speed and color faster taxis red -> would help visualize high speed streets)

## Notes
- Current dashboard state is held in memory by `dashboard-api`.
- The SSE endpoint is the primary live update path for the browser dashboard.
