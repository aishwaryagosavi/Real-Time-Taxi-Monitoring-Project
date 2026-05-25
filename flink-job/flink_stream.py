"""
BigDataTaxiProject — Flink Streaming Pipeline
==============================================
Operators:
  1. Calculate speed        (stateful, Haversine between successive locations)
  2. Calculate avg speed    (stateful, running average per taxi)
  3. Calculate distance     (stateful, cumulative Haversine sum per taxi)
  4. Store information      (Redis: avg_speed + distance per taxi)
  5. Propagate info to dashboard   (active taxis, total distance every 5s)
  5b. Propagate location every 5s  (tumbling window per taxi)
  6. Notify once if speeding       (> 50 km/h)
  7. Notify once if leaving area   (> 10 km from Forbidden City)
  8. Discard if outside 15 km

Input Kafka topic  : taxi_locations
Output Kafka topics: dashboard-aggregates, dashboard-locations, dashboard-alerts

Run:
  cd flink-jobs
  python flink_stream.py
"""

import os
os.environ["JAVA_TOOL_OPTIONS"] = (
    "--add-opens=java.base/java.util=ALL-UNNAMED "
    "--add-opens=java.base/java.lang=ALL-UNNAMED "
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED "
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED "
    "--add-opens=java.base/java.io=ALL-UNNAMED "
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED "
    "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED "
    "--add-opens=java.base/java.util.concurrent.locks=ALL-UNNAMED "
    "--add-opens=java.base/java.net=ALL-UNNAMED "
    "--add-opens=java.base/java.nio=ALL-UNNAMED "
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
    "--add-opens=java.base/java.util.stream=ALL-UNNAMED "
    "--add-opens=java.base/java.security=ALL-UNNAMED "
    "--add-opens=java.base/java.time=ALL-UNNAMED "
    "--add-opens=java.base/java.math=ALL-UNNAMED"
)

import json
import math
import time
import redis
from datetime import datetime

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext, ProcessWindowFunction
from pyflink.datastream.state import ValueStateDescriptor, ListStateDescriptor
from pyflink.common.typeinfo import Types
from pyflink.common import Time
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.connectors import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.datastream.window import TumblingProcessingTimeWindows

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
KAFKA_BROKER        = "localhost:9092"
TOPIC_INPUT         = "taxi_locations"
TOPIC_AGG           = "dashboard-aggregates"
TOPIC_LOC           = "dashboard-locations"
TOPIC_ALERTS        = "dashboard-alerts"

REDIS_HOST          = "localhost"
REDIS_PORT          = 6379

FORBIDDEN_CITY_LAT  = 39.9163
FORBIDDEN_CITY_LNG  = 116.3972
SPEED_LIMIT_KMH     = 50.0
WARN_RADIUS_KM      = 10.0
DISCARD_RADIUS_KM   = 15.0
LOCATION_WINDOW_SEC = 5

# Auto-detect JAR path: Docker container vs local Windows
if os.path.exists("/opt/flink/lib/flink-sql-connector-kafka-1.17.2.jar"):
    JAR_URL = "file:///opt/flink/lib/flink-sql-connector-kafka-1.17.2.jar"
else:
    JAR_URL = "file:///C:/flink-lib/flink-sql-connector-kafka-1.17.2.jar"


# ---------------------------------------------------------------------------
# Haversine formula
# ---------------------------------------------------------------------------
def haversine(lat1, lon1, lat2, lon2):
    R = 6371.0
    d_lat = math.radians(lat2 - lat1)
    d_lon = math.radians(lon2 - lon1)
    a = (math.sin(d_lat / 2) ** 2
         + math.cos(math.radians(lat1))
         * math.cos(math.radians(lat2))
         * math.sin(d_lon / 2) ** 2)
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


# ---------------------------------------------------------------------------
# Operators 1-4, 6-8  (stateful, keyed by taxi_id)
# ---------------------------------------------------------------------------
class TaxiProcessFunction(KeyedProcessFunction):

    def open(self, runtime_context: RuntimeContext):
        self._last_loc = runtime_context.get_state(
            ValueStateDescriptor("last_loc", Types.STRING()))
        self._total_dist = runtime_context.get_state(
            ValueStateDescriptor("total_dist", Types.FLOAT()))
        self._speeds = runtime_context.get_list_state(
            ListStateDescriptor("speeds", Types.FLOAT()))
        self._alerted_speed = runtime_context.get_state(
            ValueStateDescriptor("alerted_speed", Types.BOOLEAN()))
        self._alerted_zone = runtime_context.get_state(
            ValueStateDescriptor("alerted_zone", Types.BOOLEAN()))
        self._redis = redis.Redis(
            host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)

    def process_element(self, record: str, ctx):
        data = json.loads(record)

        # Handle end token — clear state when taxi finishes
        if data.get("type") == "end":
            self._last_loc.clear()
            self._total_dist.clear()
            self._speeds.clear()
            self._alerted_speed.clear()
            self._alerted_zone.clear()
            return

        # Parse fields — supports both lat/lng and latitude/longitude
        taxi_id = data["taxi_id"]
        lat     = float(data.get("lat") or data.get("latitude"))
        lng     = float(data.get("lng") or data.get("longitude"))

        # Parse timestamp string from T-drive format
        ts_raw = data.get("timestamp", "")
        try:
            ts = datetime.strptime(ts_raw, "%Y-%m-%d %H:%M:%S").timestamp()
        except Exception:
            ts = time.time()

        # Op 8 — discard outside 15 km
        dist_fc = haversine(lat, lng, FORBIDDEN_CITY_LAT, FORBIDDEN_CITY_LNG)
        if dist_fc > DISCARD_RADIUS_KM:
            self._last_loc.clear()
            self._total_dist.clear()
            self._speeds.clear()
            self._alerted_speed.clear()
            self._alerted_zone.clear()
            return

        # Op 1 — calculate speed between successive locations
        speed_kmh = 0.0
        last_raw  = self._last_loc.value()
        if last_raw:
            last    = json.loads(last_raw)
            delta_t = ts - last["ts"]
            if delta_t > 0:
                dist_step = haversine(last["lat"], last["lng"], lat, lng)
                speed_kmh = dist_step / (delta_t / 3600.0)
                # Op 3 — accumulate distance
                new_dist = (self._total_dist.value() or 0.0) + dist_step
                self._total_dist.update(new_dist)
            else:
                new_dist = self._total_dist.value() or 0.0
        else:
            new_dist = 0.0
            self._total_dist.update(0.0)

        self._last_loc.update(json.dumps({"lat": lat, "lng": lng, "ts": ts}))

        # Op 2 — calculate average speed
        if speed_kmh > 0:
            self._speeds.add(speed_kmh)
        all_speeds = list(self._speeds.get() or [])
        avg_speed  = sum(all_speeds) / len(all_speeds) if all_speeds else 0.0

        # Op 4 — store to Redis (updated_at = wall clock for benchmarking)
        self._redis.hset(f"taxi:{taxi_id}", mapping={
            "avg_speed":  round(avg_speed, 2),
            "distance":   round(new_dist, 3),
            "lat":        lat,
            "lng":        lng,
            "updated_at": time.time(),
        })

        # Op 5 / 5b — emit location record (windowed downstream)
        yield json.dumps({
            "type":      "location",
            "taxi_id":   taxi_id,
            "lat":       lat,
            "lng":       lng,
            "speed":     round(speed_kmh, 2),
            "avg_speed": round(avg_speed, 2),
            "distance":  round(new_dist, 3),
            "dist_fc":   round(dist_fc, 3),
            "timestamp": ts,
        })

        # Op 6 — notify once if speeding > 50 km/h
        already_speed = self._alerted_speed.value() or False
        if speed_kmh > SPEED_LIMIT_KMH and not already_speed:
            self._alerted_speed.update(True)
            yield json.dumps({
                "type":      "alert",
                "kind":      "speeding",
                "taxi_id":   taxi_id,
                "speed":     round(speed_kmh, 2),
                "lat":       lat,
                "lng":       lng,
                "message":   f"Taxi {taxi_id} speeding at {speed_kmh:.1f} km/h",
                "timestamp": ts,
            })
        elif speed_kmh <= SPEED_LIMIT_KMH:
            self._alerted_speed.update(False)

        # Op 7 — notify once if leaving 10 km zone
        already_zone = self._alerted_zone.value() or False
        if dist_fc > WARN_RADIUS_KM and not already_zone:
            self._alerted_zone.update(True)
            yield json.dumps({
                "type":      "alert",
                "kind":      "zone",
                "taxi_id":   taxi_id,
                "dist_fc":   round(dist_fc, 2),
                "lat":       lat,
                "lng":       lng,
                "message":   f"Taxi {taxi_id} left 10km zone ({dist_fc:.1f} km from FC)",
                "timestamp": ts,
            })
        elif dist_fc <= WARN_RADIUS_KM:
            self._alerted_zone.update(False)


# ---------------------------------------------------------------------------
# Op 5 — Aggregate window (all taxis, 5s tumbling)
# ---------------------------------------------------------------------------
class AggregateWindowFunction(ProcessWindowFunction):
    def process(self, key, context, elements):
        seen = {}
        for s in elements:
            e = json.loads(s)
            seen[e["taxi_id"]] = e
        total_dist = sum(e["distance"] for e in seen.values())
        avg_fleet  = (sum(e["speed"] for e in seen.values()) / len(seen)
                      if seen else 0.0)
        yield json.dumps({
            "type":            "aggregate",
            "active_taxis":    len(seen),
            "total_distance":  round(total_dist, 2),
            "avg_fleet_speed": round(avg_fleet, 2),
            "window_end":      context.window().end,
        })


# ---------------------------------------------------------------------------
# Op 5b — Location snapshot per taxi (5s tumbling)
# ---------------------------------------------------------------------------
class LocationWindowFunction(ProcessWindowFunction):
    def process(self, key, context, elements):
        latest, latest_ts = None, -1.0
        for s in elements:
            e = json.loads(s)
            if e["timestamp"] > latest_ts:
                latest_ts = e["timestamp"]
                latest    = e
        if latest:
            latest["type"] = "location_snapshot"
            yield json.dumps(latest)


# ---------------------------------------------------------------------------
# Main pipeline
# ---------------------------------------------------------------------------
def build_pipeline():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # Load Kafka connector JAR
    env.add_jars(JAR_URL)

    # Kafka source
    props = {
        "bootstrap.servers": KAFKA_BROKER,
        "group.id":          "flink-taxi-group",
        "auto.offset.reset": "latest",
    }
    consumer = FlinkKafkaConsumer(
        topics=TOPIC_INPUT,
        deserialization_schema=SimpleStringSchema(),
        properties=props,
    )
    consumer.set_start_from_latest()
    raw_stream = env.add_source(consumer, "Kafka: taxi_locations")

    # Stateful processing keyed by taxi_id
    processed = (
        raw_stream
        .key_by(lambda s: json.loads(s)["taxi_id"])
        .process(TaxiProcessFunction(), output_type=Types.STRING())
    )

    # Split into location and alert streams
    location_stream = processed.filter(
        lambda s: json.loads(s).get("type") == "location")
    alert_stream = processed.filter(
        lambda s: json.loads(s).get("type") == "alert")

    # Op 5 — Aggregate window
    agg_stream = (
        location_stream
        .key_by(lambda s: "all")
        .window(TumblingProcessingTimeWindows.of(Time.seconds(LOCATION_WINDOW_SEC)))
        .process(AggregateWindowFunction(), output_type=Types.STRING())
    )

    # Op 5b — Location snapshot per taxi
    loc_stream = (
        location_stream
        .key_by(lambda s: json.loads(s)["taxi_id"])
        .window(TumblingProcessingTimeWindows.of(Time.seconds(LOCATION_WINDOW_SEC)))
        .process(LocationWindowFunction(), output_type=Types.STRING())
    )

    # Kafka sinks
    def make_sink(topic):
        return FlinkKafkaProducer(
            topic=topic,
            serialization_schema=SimpleStringSchema(),
            producer_config={"bootstrap.servers": KAFKA_BROKER},
        )

    agg_stream.add_sink(make_sink(TOPIC_AGG))
    loc_stream.add_sink(make_sink(TOPIC_LOC))
    alert_stream.add_sink(make_sink(TOPIC_ALERTS))

    agg_stream.print("AGG")
    loc_stream.print("LOC")
    alert_stream.print("ALERT")

    env.execute("BigDataTaxiProject - Taxi Stream")


if __name__ == "__main__":
    build_pipeline()

# Implemented by: Nimisha Jethva
