"""
BigDataTaxiProject — Integrated Flink Job
==========================================
Operator assignments:
  Op1 - Calculate speed              → Anton
  Op2 - Calculate average speed      → Anton
  Op3 - Calculate distance           → Anton
  Op4 - Store to Redis               → Mazhar
  Op5 - Propagate info to dashboard  → Nimisha
  Op5b- Propagate location every 5s  → Aishwarya
  Op6 - Notify if speeding           → Divya
  Op7 - Notify if leaving area       → Divya
  Op8 - Discard outside 15km         → Divya
Run:
  docker exec flink-jobmanager flink run -py /opt/flink-job/job.py
Inspect Results:
  docker logs -f flink-taskmanager
"""
import json
import math
from datetime import datetime
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema,
    KafkaOffsetsInitializer,
)
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import WatermarkStrategy, Types
from pyflink.datastream.functions import KeyedProcessFunction, CoProcessFunction, MapFunction
from pyflink.datastream.state import ValueStateDescriptor

KAFKA_BROKER        = "kafka:9092"
KAFKA_TOPIC               = "taxi_location"
DASHBOARD_UPDATES_TOPIC   = "dashboard_taxi_updates"
DASHBOARD_ALERTS_TOPIC    = "dashboard_alerts"
SPEED_LIMIT               = 50.0   # km/h
WARNING_RADIUS_KM         = 10.0
DISCARD_RADIUS_KM         = 15.0
FORBIDDEN_CITY_LAT        = 39.9163
FORBIDDEN_CITY_LON        = 116.3972
LOCATION_WINDOW_SEC       = 5
MIN_TIME_BETWEEN_RECORDS_SEC = 25


def haversine(loc1, loc2):
    R = 6371.0
    lat1, lon1 = math.radians(loc1[0]), math.radians(loc1[1])
    lat2, lon2 = math.radians(loc2[0]), math.radians(loc2[1])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = math.sin(dlat/2)**2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon/2)**2
    return R * 2 * math.asin(math.sqrt(a))


def build_violation_flags(record):
    lat = float(record.get("lat", 0) or 0)
    lon = float(record.get("lon", 0) or 0)
    speed = float(record.get("speed", 0) or 0)

    distance = haversine((FORBIDDEN_CITY_LAT, FORBIDDEN_CITY_LON), (lat, lon))
    speeding = speed > SPEED_LIMIT
    left = distance > DISCARD_RADIUS_KM
    near_boundary = WARNING_RADIUS_KM < distance <= DISCARD_RADIUS_KM

    alerts = []
    if speeding:
        alerts.append("SPEEDING")
    if left:
        alerts.append("AREA_EXIT")
    elif near_boundary:
        alerts.append("AREA_WARNING")

    return {
        "distance_from_center": round(distance, 2),
        "speeding": speeding,
        "near_boundary": near_boundary,
        "left": left,
        "violation_types": alerts,
    }


# ===========================================================================
# Op1 — Calculate speed (Anton)
# ===========================================================================
class CalculateSpeedOperator(KeyedProcessFunction):
    """
    Stateful operator: compares each location record to the previous
    one for the same taxi and emits a JSON record enriched with speed.
    """

    def open(self, runtime_context):
        self.last_lat = runtime_context.get_state(
            ValueStateDescriptor("last_lat", Types.FLOAT()))
        self.last_lon = runtime_context.get_state(
            ValueStateDescriptor("last_lon", Types.FLOAT()))
        self.last_ts = runtime_context.get_state(
            ValueStateDescriptor("last_ts", Types.STRING()))

    def process_element(self, record_str, ctx):
        record = json.loads(record_str)
        lat  = record["lat"]
        lon  = record["lon"]
        ts   = datetime.fromisoformat(record["timestamp"])
        taxi = record["taxi_id"]

        prev_lat = self.last_lat.value()
        prev_lon = self.last_lon.value()
        prev_ts  = self.last_ts.value()

        if prev_lat is not None and prev_ts is not None:
            prev_time  = datetime.fromisoformat(prev_ts)
            time_seconds = (ts - prev_time).total_seconds()
            if time_seconds < MIN_TIME_BETWEEN_RECORDS_SEC:
                return
            time_hours = time_seconds / 3600
            distance_km = haversine((prev_lat, prev_lon), (lat, lon))
            speed = distance_km / time_hours
            yield json.dumps({
                "taxi_id":   taxi,
                "timestamp": record["timestamp"],
                "lat":       lat,
                "lon":       lon,
                "speed":     round(speed, 2)
            })

        self.last_lat.update(lat)
        self.last_lon.update(lon)
        self.last_ts.update(record["timestamp"])


# ===========================================================================
# Op2 — Calculate average speed (Anton)
# ===========================================================================
class AverageSpeedOperator(KeyedProcessFunction):
    """
    Stateful operator: computes the running average speed per taxi.
    """

    def open(self, runtime_context):
        self.total_speed = runtime_context.get_state(
            ValueStateDescriptor("total_speed", Types.DOUBLE()))
        self.count = runtime_context.get_state(
            ValueStateDescriptor("count", Types.INT()))

    def process_element(self, record_str, ctx):
        record = json.loads(record_str)
        speed  = record["speed"]
        taxi   = record["taxi_id"]

        total_speed = (self.total_speed.value() or 0) + speed
        count       = (self.count.value() or 0) + 1
        avg_speed   = total_speed / count

        self.total_speed.update(total_speed)
        self.count.update(count)

        yield json.dumps({
            "taxi_id":       taxi,
            "timestamp":     record["timestamp"],
            "speed":         round(speed, 2),
            "average_speed": round(avg_speed, 2)
        })


# ===========================================================================
# Op3 — Calculate distance (Anton)
# ===========================================================================
class CalculateDistanceOperator(KeyedProcessFunction):
    """
    Stateful operator: accumulates the total distance travelled per taxi.
    """

    def open(self, runtime_context):
        self.last_lat = runtime_context.get_state(
            ValueStateDescriptor("last_lat", Types.FLOAT()))
        self.last_lon = runtime_context.get_state(
            ValueStateDescriptor("last_lon", Types.FLOAT()))
        self.overall_distance = runtime_context.get_state(
            ValueStateDescriptor("overall_distance", Types.DOUBLE()))

    def process_element(self, record_str, ctx):
        record = json.loads(record_str)
        lat  = record["lat"]
        lon  = record["lon"]
        taxi = record["taxi_id"]

        prev_lat  = self.last_lat.value()
        prev_lon  = self.last_lon.value()
        prev_dist = self.overall_distance.value()

        if prev_lat is not None:
            distance_km      = haversine((prev_lat, prev_lon), (lat, lon))
            overall_distance = (prev_dist or 0) + distance_km
            self.overall_distance.update(overall_distance)
            yield json.dumps({
                "taxi_id":          taxi,
                "timestamp":        record["timestamp"],
                "lat":              lat,
                "lon":              lon,
                "speed":            record.get("speed", 0),
                "overall_distance": round(overall_distance, 2)
            })

        self.last_lat.update(lat)
        self.last_lon.update(lon)


# ===========================================================================
# Op3b — Overall taxi distance aggregate (simple standalone metric)
# ===========================================================================
class OverallTaxiAggregateOperator(KeyedProcessFunction):
    """
    Tracks the latest distance per taxi and emits the overall taxi count and
    total distance across all taxis.

    Disclaimer: Does not exclude taxis outside of the 15km radius and taxis that are stale.
    """

    def open(self, runtime_context):
        self.aggregate_state = runtime_context.get_state(
            ValueStateDescriptor("aggregate_state", Types.STRING()))

    def process_element(self, record_str, ctx):
        record = json.loads(record_str)
        taxi_id = record["taxi_id"]
        taxi_distance = float(record.get("overall_distance", 0) or 0)

        raw_state = self.aggregate_state.value()
        distances = json.loads(raw_state) if raw_state else {}
        distances[taxi_id] = taxi_distance

        overall_taxis = len(distances)
        overall_distance = round(sum(distances.values()), 2)

        self.aggregate_state.update(json.dumps({
            "overall_taxis": overall_taxis,
            "overall_distance": overall_distance
        }))

        yield json.dumps({
            "overall_taxis": overall_taxis,
            "overall_distance": overall_distance,
        })


# ===========================================================================
# Op4 — Store to Redis (Mazhar)
# ===========================================================================
class WriteAvgToRedis(MapFunction):
    """Writes average speed per taxi to Redis. Connection opened once per task."""

    def open(self, runtime_context):
        import redis
        self.r = redis.Redis(host="redis", port=6379, decode_responses=True)

    def map(self, value):
        data = json.loads(value)
        self.r.hset(data["taxi_id"], mapping={
            "average_speed": str(data.get("average_speed", 0))
        })
        return value


class WriteDistanceToRedis(MapFunction):
    """Writes total distance per taxi to Redis. Connection opened once per task."""

    def open(self, runtime_context):
        import redis
        self.r = redis.Redis(host="redis", port=6379, decode_responses=True)

    def map(self, value):
        data = json.loads(value)
        self.r.hset(data["taxi_id"], mapping={
            "total_distance": str(data.get("overall_distance", 0))
        })
        return value


# ===========================================================================
# Op5 — Combine metrics and produce Kafka dashboard events
# ===========================================================================
class CombineTaxiMetricsOperator(CoProcessFunction):
    """
    Combines average speed and overall distance into a single taxi update.
    """

    def open(self, runtime_context):
        self.last_avg = runtime_context.get_state(
            ValueStateDescriptor("last_avg", Types.DOUBLE()))
        self.last_distance = runtime_context.get_state(
            ValueStateDescriptor("last_distance", Types.STRING()))

    def _emit_combined(self, taxi_id, avg_speed, distance_record):
        if distance_record is None or avg_speed is None:
            return
        distance_data = json.loads(distance_record)
        combined = {
            "taxi_id":          taxi_id,
            "timestamp":        distance_data.get("timestamp"),
            "lat":              distance_data.get("lat"),
            "lon":              distance_data.get("lon"),
            "speed":            distance_data.get("speed", 0),
            "average_speed":    round(avg_speed, 2),
            "overall_distance": distance_data.get("overall_distance", 0),
        }
        combined.update(build_violation_flags(combined))
        yield json.dumps(combined)

    def process_element1(self, avg_record_str, ctx):
        record = json.loads(avg_record_str)
        taxi = record["taxi_id"]
        avg_speed = float(record.get("average_speed", 0))
        self.last_avg.update(avg_speed)

        distance_record = self.last_distance.value()
        if distance_record is not None:
            yield from self._emit_combined(taxi, avg_speed, distance_record)

    def process_element2(self, distance_record_str, ctx):
        record = json.loads(distance_record_str)
        taxi = record["taxi_id"]
        self.last_distance.update(distance_record_str)

        avg_speed = self.last_avg.value()
        if avg_speed is not None:
            yield from self._emit_combined(taxi, avg_speed, distance_record_str)


def generate_alert(record_str):
    record = json.loads(record_str)
    flags = build_violation_flags(record)
    if not flags["violation_types"]:
        return None

    return json.dumps({
        "taxi_id": record.get("taxi_id"),
        "timestamp": record.get("timestamp"),
        "lat": float(record.get("lat", 0) or 0),
        "lon": float(record.get("lon", 0) or 0),
        "speed": round(float(record.get("speed", 0) or 0), 2),
        "distance_from_center": flags["distance_from_center"],
        "speeding": flags["speeding"],
        "near_boundary": flags["near_boundary"],
        "left": flags["left"],
        "alerts": flags["violation_types"],
    })



def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(4)

    source = (KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_topics(KAFKA_TOPIC)
        .set_group_id("flink-taxi-group")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build())

    stream = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "Kafka Source"
    )

    # Op1 — Calculate speed (Anton)
    speed_stream = (stream
        .key_by(lambda msg: json.loads(msg)["taxi_id"])
        .process(CalculateSpeedOperator(), output_type=Types.STRING())
    )

    # Op2 — Average speed (Anton)
    avg_speed_stream = (speed_stream
        .key_by(lambda msg: json.loads(msg)["taxi_id"])
        .process(AverageSpeedOperator(), output_type=Types.STRING())
    )

    # Op3 — Distance (Anton)
    distance_stream = (speed_stream
        .key_by(lambda msg: json.loads(msg)["taxi_id"])
        .process(CalculateDistanceOperator(), output_type=Types.STRING())
    )

    # Op3b — Overall taxi count and distance aggregate
    aggregate_stream = (distance_stream
        .key_by(lambda _: "all")
        .process(OverallTaxiAggregateOperator(), output_type=Types.STRING())
    )

    # Op4 — Store to Redis (Mazhar)
    avg_speed_stream.map(WriteAvgToRedis(), output_type=Types.STRING())
    distance_stream.map(WriteDistanceToRedis(), output_type=Types.STRING())

    # Op5 — Combine metrics and send taxi updates
    taxi_update_stream = (avg_speed_stream
        .connect(distance_stream)
        .key_by(
            lambda msg: json.loads(msg)["taxi_id"],
            lambda msg: json.loads(msg)["taxi_id"],
        )
        .process(CombineTaxiMetricsOperator(), output_type=Types.STRING())
    )

    # Op5 — Emit alerts immediately
    alert_stream = (speed_stream
        .map(generate_alert, output_type=Types.STRING())
        .filter(lambda x: x is not None)
    )

    taxi_update_sink = (KafkaSink.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(DASHBOARD_UPDATES_TOPIC)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .build())

    alert_sink = (KafkaSink.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(DASHBOARD_ALERTS_TOPIC)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .build())

    taxi_update_stream.sink_to(taxi_update_sink)
    alert_stream.sink_to(alert_sink)

    # Print stream outputs for debugging and monitoring
    speed_stream.print()
    avg_speed_stream.print()
    distance_stream.print()
    taxi_update_stream.print()
    alert_stream.print()

    env.execute("Taxi Fleet Monitoring")


if __name__ == "__main__":
    main()