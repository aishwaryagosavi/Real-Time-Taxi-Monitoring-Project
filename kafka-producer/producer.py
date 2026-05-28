import json, time
from itertools import groupby
from confluent_kafka import Producer, KafkaException
from config import KAFKA_BROKER, KAFKA_TOPIC, TAXI_LOG_DIR, SPEED_MULTIPLIER, NUM_TAXIS
# from reader import read_locations

def wait_for_kafka(broker, retries=20, delay=5):
    print("Waiting for Kafka to be ready...")
    for i in range(retries):
        try:
            p = Producer({"bootstrap.servers": broker})
            p.list_topics(timeout=5)
            print("Kafka is ready!")
            return p
        except Exception as e:
            print(f"Attempt {i+1}/{retries} failed, retrying in {delay}s...")
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka after multiple retries")

import os
from datetime import datetime

def read_locations(directory, num_taxis=None):
    records = []
    taxi_ids_seen = set()

    for filename in os.listdir(directory):
        if not filename.endswith(".txt"):
            continue

        filepath = os.path.join(directory, filename)
        with open(filepath) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue

                parts = line.split(",")
                taxi_id = parts[0]

                # filter taxis early
                if num_taxis is not None:
                    if taxi_id not in taxi_ids_seen:
                        if len(taxi_ids_seen) >= num_taxis:
                            continue
                        taxi_ids_seen.add(taxi_id)
                        #print("add taxi_id", taxi_id)

                records.append({
                    "taxi_id": taxi_id,
                    "timestamp": datetime.fromisoformat(parts[1]),
                    "lon": float(parts[2]),
                    "lat": float(parts[3])
                })

    
    # remove duplicates
    unique_records = list({
        (
            r["taxi_id"], r["timestamp"], r["lat"], r["lon"]
        ): r
        for r in records
    }.values())

    # sort by timestamp
    unique_records.sort(key=lambda r: r["timestamp"])

    return unique_records


def run():
    p = wait_for_kafka(KAFKA_BROKER)
    records = read_locations(TAXI_LOG_DIR, num_taxis=NUM_TAXIS)
    print(f"Read {len(records)} records from logs")

    unique = set(
        (r["taxi_id"], r["timestamp"], r["lat"], r["lon"])
        for r in records
    )

    print(len(unique))

    prev_ts = None
    for ts, group in groupby(records, key=lambda r: r["timestamp"]):
        group = list(group)
        if prev_ts is not None:
            gap = (ts - prev_ts).total_seconds()
            if SPEED_MULTIPLIER > 0:
                time.sleep(gap / SPEED_MULTIPLIER)
        for record in group:
            payload = json.dumps(record, default=str).encode("utf-8")
            p.produce(KAFKA_TOPIC, key=record["taxi_id"], value=payload)
        p.flush()
        prev_ts = ts
        print(f"Sent batch @ {ts} ({len(group)} records)")

if __name__ == "__main__":
    run()
