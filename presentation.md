# Real-Time Traffic Monitoring Project — Demo Commands

##  1. Start the system
```bash
docker compose up -d --build
```

### Check that kafka is runnning, wait for it:
```bash
docker logs kafka-init
```

## 2. Look at the messages of the producer:
```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic taxi_location \
  --from-beginning
```

## 3. Create the flink-job:
```bash
docker exec flink-jobmanager flink run -d -py /opt/flink-job/job.py
```

### Check the job is running:
```bash
docker exec flink-jobmanager flink list
```
### Look at the logs to see that the operators are running:
```bash
docker logs -f flink-taskmanager
```
## 4. Check redis:
```bash
docker exec -it redis redis-cli
```

### Get the keys:
```bash
KEYS *
```

### Get the data:
```bash
HGETALL 2932
```