import os
from datetime import datetime

def read_locations(directory):
    records = []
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
                records.append({
                    "taxi_id":   parts[0],
                    "timestamp": datetime.fromisoformat(parts[1]),
                    "lon":       float(parts[2]),
                    "lat":       float(parts[3])
                })
    records.sort(key=lambda r: r["timestamp"])
    return records