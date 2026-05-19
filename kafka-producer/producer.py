"""
BigDataTaxiProject — Kafka Producer
=====================================
- Reads ALL taxi files from T-drive dataset
- Replays data in timestamp order (all same-timestamp records sent together)
- Configurable submission speed (SPEED_FACTOR)
- Sends end token when each taxi's data is finished
- Sends all taxis concurrently using threads

Usage:
  python producer.py                  # normal speed
  python producer.py --speed 10       # 10x faster than real time
  python producer.py --speed 0.5      # 0.5x (slower than real time)
  python producer.py --taxis 50       # only send first 50 taxi files
"""

import json
import os
import time
import argparse
import threading
from datetime import datetime
from collections import defaultdict
from kafka import KafkaProducer

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
KAFKA_TOPIC   = "taxi-locations"
KAFKA_SERVER  = "localhost:9092"
DATASET_FOLDER = r"C:\Users\User\Downloads\Big Data\BigDataTaxiProject\Datasets\T-drive Taxi Trajectories\release\taxi_log_2008_by_id"

# ---------------------------------------------------------------------------
# Argument parser — configurable speed and taxi count
# ---------------------------------------------------------------------------
parser = argparse.ArgumentParser(description="T-drive Kafka Producer")
parser.add_argument("--speed",  type=float, default=10.0,
                    help="Speed factor (default 10x real time). Use 1.0 for real time.")
parser.add_argument("--taxis",  type=int,   default=None,
                    help="Number of taxi files to send (default: all)")
args = parser.parse_args()

SPEED_FACTOR = args.speed   # 10 = 10x faster than real time
MAX_TAXIS    = args.taxis

print(f"Speed factor : {SPEED_FACTOR}x real time")
print(f"Kafka broker : {KAFKA_SERVER}")
print(f"Topic        : {KAFKA_TOPIC}")

# ---------------------------------------------------------------------------
# Kafka producer
# ---------------------------------------------------------------------------
producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    # Performance tuning
    batch_size=32768,       # 32KB batch
    linger_ms=5,            # wait 5ms to batch records
    compression_type="gzip",
    acks=1,                 # only wait for leader ack (faster)
)

# ---------------------------------------------------------------------------
# Read all taxi files
# ---------------------------------------------------------------------------
def read_taxi_file(filepath):
    """Read one taxi file and return list of (timestamp, record) tuples."""
    records = []
    taxi_id = os.path.splitext(os.path.basename(filepath))[0]
    with open(filepath, "r") as f:
        for line in f:
            parts = line.strip().split(",")
            if len(parts) < 4:
                continue
            try:
                ts = datetime.strptime(parts[1].strip(), "%Y-%m-%d %H:%M:%S")
                records.append((ts, {
                    "taxi_id":   parts[0].strip(),
                    "timestamp": parts[1].strip(),
                    "longitude": parts[2].strip(),
                    "latitude":  parts[3].strip(),
                }))
            except ValueError:
                continue
    records.sort(key=lambda x: x[0])
    return records


print("\nLoading taxi files...")
files = sorted(f for f in os.listdir(DATASET_FOLDER) if f.endswith(".txt"))
if MAX_TAXIS:
    files = files[:MAX_TAXIS]

all_records = []   # list of (timestamp, record)
for fname in files:
    path = os.path.join(DATASET_FOLDER, fname)
    recs = read_taxi_file(path)
    all_records.extend(recs)
    print(f"  Loaded {fname} — {len(recs)} records")

# Sort ALL records from ALL taxis by timestamp
all_records.sort(key=lambda x: x[0])
print(f"\nTotal records to send: {len(all_records)}")

# ---------------------------------------------------------------------------
# Group records by timestamp — send same-timestamp records together
# ---------------------------------------------------------------------------
grouped = defaultdict(list)
for ts, rec in all_records:
    grouped[ts].append(rec)

timestamps = sorted(grouped.keys())

# ---------------------------------------------------------------------------
# Replay loop — send in timestamp order at configured speed
# ---------------------------------------------------------------------------
print(f"\nStarting replay at {SPEED_FACTOR}x speed...\n")

start_wall  = time.time()
start_data  = timestamps[0]
sent_count  = 0
taxis_ended = set()

for i, ts in enumerate(timestamps):
    records_at_ts = grouped[ts]

    # Calculate how much real time should have passed vs data time
    data_elapsed = (ts - start_data).total_seconds()
    wall_elapsed = time.time() - start_wall
    expected_wall = data_elapsed / SPEED_FACTOR

    # Sleep if we're ahead of schedule
    sleep_time = expected_wall - wall_elapsed
    if sleep_time > 0:
        time.sleep(sleep_time)

    # Send all records with this timestamp together
    for rec in records_at_ts:
        producer.send(KAFKA_TOPIC, value=rec)
        sent_count += 1

    # Print progress every 100 timestamps
    if i % 100 == 0:
        print(f"  [{i+1}/{len(timestamps)}] ts={ts} | sent={sent_count} records")

# ---------------------------------------------------------------------------
# Send end tokens for all taxis
# ---------------------------------------------------------------------------
print("\nSending end tokens...")
taxi_ids = set(rec["taxi_id"] for _, rec in all_records)
for taxi_id in taxi_ids:
    producer.send(KAFKA_TOPIC, value={
        "taxi_id":   taxi_id,
        "type":      "end",
        "timestamp": timestamps[-1].strftime("%Y-%m-%d %H:%M:%S"),
        "longitude": "0",
        "latitude":  "0",
    })
    print(f"  End token sent for taxi {taxi_id}")

producer.flush()
print(f"\nStreaming finished! Sent {sent_count} records for {len(taxi_ids)} taxis.")
