"""
BigDataTaxiProject — Integrated Flink Job
==========================================
Operator assignments:
  Op1 - Calculate speed              → Anton
  Op2 - Calculate average speed      → Anton
  Op3 - Calculate distance           → Anton
  Op4 - Store to Redis               → Mazhar
  Op5 - Propagate info to dashboard  → Nimisha
  Op5b- Propagate location every 5s  → Nimisha
  Op6 - Notify if speeding           → Aishwarya
  Op7 - Notify if leaving area       → Divya
  Op8 - Discard outside 15km        → Divya
Run:
  docker exec flink-jobmanager flink run -py /opt/flink-job/job.py
Inspect Results:
  docker logs -f flink-taskmanager
"""
import json
import math
from datetime import datetime
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import WatermarkStrategy, Types, Time
from pyflink.datastream.functions import KeyedProcessFunction, ProcessWindowFunction, MapFunction
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.window import TumblingProcessingTimeWindows

KAFKA_BROKER        = "kafka:9092"
KAFKA_TOPIC         = "taxi_location"
SPEED_LIMIT         = 50.0   # km/h
WARNING_RADIUS_KM   = 10.0
DISCARD_RADIUS_KM   = 15.0
FORBIDDEN_CITY_LAT  = 39.9165
FORBIDDEN_CITY_LON  = 116.4074
LOCATION_WINDOW_SEC = 5


def haversine(loc1, loc2):
    R = 6371.0
    lat1, lon1 = math.radians(loc1[0]), math.radians(loc1[1])
    lat2, lon2 = math.radians(loc2[0]), math.radians(loc2[1])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = math.sin(dlat/2)**2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon/2)**2
    return R * 2 * math.asin(math.sqrt(a))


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
            time_hours = (ts - prev_time).total_seconds() / 3600
            if time_hours > 0:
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


# # ===========================================================================
# # Op4 — Store to Redis (Mazhar)
# # ===========================================================================
# class WriteAvgToRedis(MapFunction):
#     """Writes average speed per taxi to Redis. Connection opened once per task."""

#     def open(self, runtime_context):
#         import redis
#         self.r = redis.Redis(host="redis", port=6379, decode_responses=True)

#     def map(self, value):
#         data = json.loads(value)
#         self.r.hset(data["taxi_id"], mapping={
#             "average_speed": str(data.get("average_speed", 0))
#         })
#         return value


# class WriteDistanceToRedis(MapFunction):
#     """Writes total distance per taxi to Redis. Connection opened once per task."""

#     def open(self, runtime_context):
#         import redis
#         self.r = redis.Redis(host="redis", port=6379, decode_responses=True)

#     def map(self, value):
#         data = json.loads(value)
#         self.r.hset(data["taxi_id"], mapping={
#             "total_distance": str(data.get("overall_distance", 0))
#         })
#         return value


# # ===========================================================================
# # Op5 — Propagate information to dashboard (Nimisha Jethva)
# # ===========================================================================
# class PropagateInfoToDashboard(ProcessWindowFunction):
#     """
#     Tumbling 5-second window over ALL taxis.
#     Calculates:
#       - Amount of all currently driving taxis
#       - Overall distance covered by all taxis
#     Forwards aggregated data to dashboard every 5 seconds.
#     """

#     def process(self, key, context, elements):
#         seen = {}
#         for s in elements:
#             e = json.loads(s)
#             taxi_id = e.get("taxi_id")
#             if taxi_id:
#                 seen[taxi_id] = e

#         active_taxis   = len(seen)
#         total_distance = sum(
#             float(e.get("overall_distance", 0)) for e in seen.values()
#         )

#         print(f"[Op5] Active taxis: {active_taxis}, "
#               f"Total distance: {total_distance:.2f} km")

#         yield json.dumps({
#             "type":           "aggregate",
#             "active_taxis":   active_taxis,
#             "total_distance": round(total_distance, 2),
#             "window_end":     context.window().end,
#         })


# # ===========================================================================
# # Op5b — Propagate location to dashboard (Aishwarya)
# # ===========================================================================
# class PropagateLocationOperator(KeyedProcessFunction):
#     """
#     Forwards the location of each taxi every 5 seconds.
#     All location updates in between are skipped.
#     """

#     def open(self, runtime_context):
#         self.last_sent_ts = runtime_context.get_state(
#             ValueStateDescriptor("last_sent_ts", Types.LONG()))

#     def process_element(self, record_str, ctx):
#         record = json.loads(record_str)
#         taxi   = record["taxi_id"]
#         lat    = record["lat"]
#         lon    = record["lon"]

#         current_ts = int(datetime.fromisoformat(record["timestamp"]).timestamp())
#         last_ts    = self.last_sent_ts.value()

#         if last_ts is None or (current_ts - last_ts) >= 5:
#             self.last_sent_ts.update(current_ts)
#             print(f"[Op5b] Taxi {taxi} location: lat={lat}, lon={lon}")
#             yield json.dumps({
#                 "type":      "location",
#                 "taxi_id":   taxi,
#                 "lat":       lat,
#                 "lon":       lon,
#                 "timestamp": record["timestamp"]
#             })


# # ===========================================================================
# # Op6/7/8 — Notify speeding, zone violations, discard (Divya)
# # ===========================================================================
# def notify_and_filter(record):
#     try:
#         data      = json.loads(record)
#         taxi_id   = data.get("taxi_id")
#         lat       = float(data.get("lat", 0))
#         lon       = float(data.get("lon", 0))
#         speed_kmh = float(data.get("speed", 0))

#         # Op6 — Notify if speeding
#         if speed_kmh > SPEED_LIMIT:
#             print(f"[Op6] SPEEDING: Taxi {taxi_id} at {speed_kmh:.2f} km/h")

#         # Op7/8 — Check distance from Forbidden City
#         distance = haversine(
#             (FORBIDDEN_CITY_LAT, FORBIDDEN_CITY_LON), (lat, lon))

#         if distance > DISCARD_RADIUS_KM:
#             print(f"[Op8] DISCARD: Taxi {taxi_id} is {distance:.1f} km from FC")
#             return None
#         elif distance > WARNING_RADIUS_KM:
#             print(f"[Op7] WARNING: Taxi {taxi_id} is {distance:.1f} km from FC")

#     except Exception as e:
#         print(f"Error: {e}")

#     return record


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

    # # Op4 — Store to Redis (Mazhar)
    # avg_speed_stream.map(WriteAvgToRedis(), output_type=Types.STRING())
    # distance_stream.map(WriteDistanceToRedis(), output_type=Types.STRING())

    # # Op5 — Propagate info to dashboard (Nimisha)
    # agg_stream = (distance_stream
    #     .key_by(lambda msg: "all")
    #     .window(TumblingProcessingTimeWindows.of(
    #         Time.seconds(LOCATION_WINDOW_SEC)))
    #     .process(PropagateInfoToDashboard(), output_type=Types.STRING())
    # )

    # # Op5b — Propagate location every 5s (Aishwarya)
    # location_stream = (speed_stream
    #     .key_by(lambda msg: json.loads(msg)["taxi_id"])
    #     .process(PropagateLocationOperator(), output_type=Types.STRING())
    # )

    # # Op6/7/8 — Notify speeding/zone, discard (Divya)
    # filtered_stream = (speed_stream
    #     .map(notify_and_filter, output_type=Types.STRING())
    #     .filter(lambda x: x is not None)
    # )

    # Print all outputs for feedback
    speed_stream.print()
    avg_speed_stream.print()
    distance_stream.print()
    # agg_stream.print()        # Op5  - Nimisha
    # location_stream.print()   # Op5b - Aishwarya
    # filtered_stream.print()   # Op6/7/8

    env.execute("Taxi Fleet Monitoring")


if __name__ == "__main__":
    main()