# BD26_Project_T3_B: Real-Time Traffic Monitoring Project

## Description
This project is an attempt to implement a stream-processing application for managing real time taxi location data. It should be able to compute statistics like speed, average speed, and overall distance for each taxi. The project also includes a dashboard with a map, important statistics and alerts for speeding taxis or ones that leave the designated area. 
The real-time data aquisition is simulated using a kafka producer that read from the files in /taxi_log. 

## Setup

1. Clone the repo and add the taxi data (not included):

```bash
clone <your-repo> && cd bd26_project_t3_b
cp -r /path/to/taxi_log ./taxi_log
```


2. Start the system
```bash
docker compose up -d --build
```

3. Check that kafka is running, wait for it:
```bash
docker logs kafka-init
```

4. The dashboard API service is available at http://localhost:8000 and consumes Kafka topics:
   - `dashboard_taxi_updates`
   - `dashboard_alerts`

   Endpoints:
   - `GET /api/taxis`
   - `GET /api/stats`
   - `GET /api/alerts`
   - `GET /` for the simple HTML dashboard page

5. Look at the messages of the producer:
```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic taxi_location \
  --from-beginning
```

4. Look at the messages of the producer:
```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic taxi_location \
  --from-beginning
```

5. Check logs of producer (wait a couple of minutes):
```bash
docker logs -f producer
```

6. Create the flink-job:
```bash
docker exec flink-jobmanager flink run -d -py /opt/flink-job/job.py
```

7. Check the job is running:
```bash
docker exec flink-jobmanager flink list
```
8. Look at the logs to see that the operators are running:
```bash
docker logs -f flink-taskmanager
```

9. Check dashboard API logs if the web UI does not update:
```bash
docker logs -f dashboard-api
```

## Check redis:
1. Start CLI
```bash
docker exec -it redis redis-cli
```

2. Get the keys:
```bash
KEYS *
```

3. Get the data:
```bash
HGETALL 2932
```
---

## Monitoring & Debugging

### Check Kafka init container logs (topic creation)

```bash
docker logs kafka-init
```

---

### Manually create topic (if init fails)

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists \
  --topic taxi_location --bootstrap-server localhost:9092 \
  --partitions 20 --replication-factor 1
```

---

### View producer logs (important for debugging ingestion issues)

```bash
docker logs -f producer
```

---

### Restart producer (if Kafka was not ready at startup)

```bash
docker compose restart producer
```

---

### View Kafka topic messages for taxi_location

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic taxi_location \
  --from-beginning
```

---

### Check running Flink jobs

```bash
docker exec flink-jobmanager flink list
```

---

### View Flink TaskManager logs (runtime execution + errors)

```bash
docker logs -f flink-taskmanager
```

---

## Notes

* If the producer fails with `Connection refused`, Kafka was not ready yet → restart producer.
* If Flink job does not appear in UI, check JobManager logs.
* If no data flows, verify Kafka topic using the consumer command above.

---

## Dashboard Ideas

### Map 
#### Important Features
* should contain all taxis as dots
* option to only show a subsection of taxis (e.g. all speeding taxis)
* option to show individual taxis

#### Additional Ideas
* show history for individual taxis
* show density map (live or historic with time-slider)
* zoom or windowing for the map
* show speed map (to analyze high traffic zones and stuff)
* legend with scale (and compass)

### Alerts
#### Important Features
* pop up alerts for speeding and leave_area
* some history of alerts 

#### Additional Ideas
* mark taxis with alert in color on the map
* special alert for repeated offences

### Statistics
#### Important Features
* overall number of taxis
* overall distance
* overall average speed

#### Additional Features
* statistics per taxi (maybe combine with map: select one taxi and show the statistics and the location on the map)
  * also show history of alerts for the selected taxi
  * select either in the list or on the map


### Further
* add search bars
* show how delayed the current data is

```
┌─────────────────────────────────────────────────────────────────────────────┐
│  🚕 FleetWatch                                              🔔 3  ⚙ Settings│
├─────────────────────────────────────────┬───────────────────────────────────┤
│  👁 All  👁 Speeding (red)               │  STATISTICS                       │
│  👁 Alert    👁 Idle (green)             │                                   │
│                                         ├───────────────────────────────────┤
│                                         │  TAXI LIST  [Search taxis...]     │
│                                         │                                   │
│                                         │                                   │
│                  MAP                    │                                   │
│                                         ├───────────────────────────────────┤
│                                         │  TAXI DETAIL / HISTORY            │
│                                  + –    │                                   │
│                                         │                                   │
└─────────────────────────────────────────┴───────────────────────────────────┘

```



---

## Project status
If you have run out of energy or time for your project, put a note at the top of the README saying that development has slowed down or stopped completely. Someone may choose to fork your project or volunteer to step in as a maintainer or owner, allowing your project to keep going. You can also make an explicit request for maintainers.
