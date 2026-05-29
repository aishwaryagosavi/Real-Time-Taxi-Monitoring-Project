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
                # remove records that have missing data
                if len(parts) != 4:
                        continue
                taxi_id = parts[0]

                # reduce number of taxis
                if num_taxis is not None:
                    if taxi_id not in taxi_ids_seen:
                        if len(taxi_ids_seen) >= num_taxis:
                            continue
                        taxi_ids_seen.add(taxi_id)      

                records.append({
                    "taxi_id": taxi_id,
                    "timestamp": datetime.fromisoformat(parts[1]),
                    "lon": float(parts[2]),
                    "lat": float(parts[3])
                })

    
    # remove duplicates, not time critical because only called once at startup
    unique_records = list({
        (
            r["taxi_id"], r["timestamp"], r["lat"], r["lon"]
        ): r
        for r in records
    }.values())

    # sort by timestamp
    unique_records.sort(key=lambda r: r["timestamp"])
    return unique_records