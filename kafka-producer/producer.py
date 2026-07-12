import json, time
from itertools import groupby
from confluent_kafka import Producer, KafkaException
from config import KAFKA_BROKER, KAFKA_TOPIC, TAXI_LOG_DIR, SPEED_MULTIPLIER, NUM_TAXIS
from reader import read_locations

def wait_for_kafka(broker, retries=20, delay=5):
    print("Waiting for Kafka to be ready...")
    time.sleep(5)
    for i in range(retries):
        try:
            time.sleep(delay)
            p = Producer({"bootstrap.servers": broker})
            p.list_topics(timeout=5)
            print("Kafka is ready!")
            return p
        except Exception as e:
            print(f"Attempt {i+1}/{retries} failed, retrying in {delay}s...")
            time.sleep(delay)
    raise RuntimeError("Could not connect to Kafka after multiple retries")


def run():
    p = wait_for_kafka(KAFKA_BROKER)
    records = read_locations(TAXI_LOG_DIR, num_taxis=NUM_TAXIS)
    print(f"Read {len(records)} records from logs")
    print("\n".join(str(r["timestamp"]) for r in records[:100]))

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
            #print(f"  taxi {record['taxi_id']} @ ({record['lat']}, {record['lon']})")
        p.flush()
        prev_ts = ts
        print(f"Sent batch @ {ts} ({len(group)} records)")

if __name__ == "__main__":
    run()
