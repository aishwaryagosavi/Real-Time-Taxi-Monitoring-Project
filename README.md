# BD26 Project T3 B: Real-Time Taxi Monitoring

This project is a streaming pipeline for taxi trajectory data built with Kafka, Flink, Redis, and a FastAPI dashboard. It ingests raw taxi logs, computes live per-taxi metrics, and exposes the results through a browser dashboard and API endpoints.

## What Runs Where

- `kafka-producer` reads trajectory files and publishes raw taxi positions to Kafka topic `taxi_location`.
- `flink-job` consumes `taxi_location`, computes metrics and alerts, then publishes dashboard updates via Kafka.
- `dashboard-api` consumes the stream output and serves the web dashboard and the SSE stream used for live updates.
- `redis` stores shared state used by the streaming components.

## Prerequisites

- Docker
- Docker Compose
- Taxi log files should be stored in `taxi_log/`

## Configuration

The producer is configured in [kafka-producer/config.py](kafka-producer/config.py) and exposes a few useful knobs:

- `SPEED_MULTIPLIER` controls how fast the producer publishes the taxi records.
- `NUM_TAXIS` controls how many taxi streams are published.

The Flink job also includes a smoothing threshold in [flink-job/job.py](flink-job/job.py):

- `MIN_TIME_BETWEEN_RECORDS_SEC` filters out location updates that arrive too quickly for the same taxi, which helps smooth noisy location data and avoid erroneous speeding alerts.

## Start the Project

The full stack starts with one command:

```bash
docker compose up -d --build
```

Then open:

- http://localhost:8000/

If parts of the dashboard look out of sync after a rebuild, run `docker compose down` first and then bring the stack back up. The Kafka data volume is preserved across `docker compose up -d --build`, so old messages or offsets can survive and make the dashboard, Flink, and producer look inconsistent.

## Useful Commands

### Check Kafka initialization

```bash
docker logs kafka-init
```

### Start the Flink job

```bash
docker exec flink-jobmanager flink run -d -py /opt/flink-job/job.py
```

### Check that Flink is running

```bash
docker exec flink-jobmanager flink list
```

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

### Inspect Redis state

```bash
docker exec -it redis redis-cli
KEYS *
HGETALL 2932
```

## Dashboard API

- `GET /` dashboard HTML page
- `GET /api/stream/dashboard` SSE stream of dashboard snapshots

## Troubleshooting

### Kafka is not ready yet

If the producer fails during startup, wait for Kafka to finish initializing and check the bootstrap logs:

```bash
docker logs kafka-init
docker logs -f kafka
```

Then restart the producer:

```bash
docker compose restart producer
```

### Flink job is not producing data

Check the job manager, task manager, and job list:

```bash
docker exec flink-jobmanager flink list
docker logs -f flink-jobmanager
docker logs -f flink-taskmanager
```

If the job is missing, submit it again:

```bash
docker exec flink-jobmanager flink run -d -py /opt/flink-job/job.py
```

### Dashboard opens but does not update

Check the dashboard API and confirm the SSE path is active:

```bash
docker logs -f dashboard-api
curl -N http://localhost:8000/api/stream/dashboard
```

If the stream is empty, verify that Kafka and Flink are both running and that the producer is publishing messages.

### No events appear in Kafka

Inspect the producer and consume the topic directly:

```bash
docker logs -f producer
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic taxi_location \
  --from-beginning
```

### Redis data looks stale or missing

Use redis-cli to inspect keys and taxi records:

```bash
docker exec -it redis redis-cli
KEYS *
SCAN 0
HGETALL 2932
```

### Rebuild everything from scratch

If the stack gets into a bad state, stop it first and then rebuild:

```bash
docker compose down
docker compose up -d --build
```

If the sync issue still comes back, reset the persistent Kafka state as well:

```bash
docker compose down -v
docker compose up -d --build
```

Use the `-v` option only when you want a clean slate, because it removes the stored Kafka volume and any existing topic data.

## Notes

- The dashboard state is held in memory by `dashboard-api`.
- The SSE endpoint is the primary live update path for the browser dashboard.
- If you change the taxi data under `taxi_log/`, rebuild or restart the producer so it picks up the new input.
- If the dashboard looks inconsistent after a rebuild, restart the stack or remove volumes so Kafka and the in-memory dashboard state start cleanly together.
