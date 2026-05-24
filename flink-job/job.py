import json
import math
from datetime import datetime
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common import WatermarkStrategy, Types, Time
from pyflink.datastream.functions import KeyedProcessFunction, ProcessWindowFunction
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.window import TumblingProcessingTimeWindows

KAFKA_BROKER  = "kafka:9092"
KAFKA_TOPIC   = "taxi_location"
SPEED_LIMIT   = 60.0  # km/h
LOCATION_WINDOW_SEC = 5  # Forward location every 5 seconds

def haversine(loc1, loc2):
    """Calculate distance in km between two (lat, lon) tuples."""
    R = 6371.0
    lat1, lon1 = math.radians(loc1[0]), math.radians(loc1[1])
    lat2, lon2 = math.radians(loc2[0]), math.radians(loc2[1])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = math.sin(dlat/2)**2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon/2)**2
    return R * 2 * math.asin(math.sqrt(a))


class CalculateSpeedOperator(KeyedProcessFunction):
    """
    Stateful operator: compares each location record to the previous
    one for the same taxi and emits a JSON record enriched with speed.
    Yields nothing for the first record of each taxi (no previous point).
    """

    def open(self, runtime_context):
        self.last_lat = runtime_context.get_state(
            ValueStateDescriptor("last_lat", Types.FLOAT())
        )
        self.last_lon = runtime_context.get_state(
            ValueStateDescriptor("last_lon", Types.FLOAT())
        )
        self.last_ts = runtime_context.get_state(
            ValueStateDescriptor("last_ts", Types.STRING())
        )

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


class AverageSpeedOperator(KeyedProcessFunction):
    """
    Stateful operator: computes the running average speed per taxi
    over all records received so far.
    """

    def open(self, runtime_context):
        self.total_speed = runtime_context.get_state(
            ValueStateDescriptor("total_speed", Types.DOUBLE())
        )
        self.count = runtime_context.get_state(
            ValueStateDescriptor("count", Types.INT())
        )

    def process_element(self, record_str, ctx):
        record = json.loads(record_str)
        speed  = record["speed"]
        taxi   = record["taxi_id"]

        total_speed = self.total_speed.value()
        count       = self.count.value()

        total_speed = (total_speed or 0) + speed
        count       = (count or 0) + 1

        average_speed = total_speed / count

        self.total_speed.update(total_speed)
        self.count.update(count)

        yield json.dumps({
            "taxi_id":       taxi,
            "timestamp":     record["timestamp"],
            "speed":         round(speed, 2),
            "average_speed": round(average_speed, 2)
        })


class CalculateDistanceOperator(KeyedProcessFunction):
    """
    Stateful operator: accumulates the total distance travelled per taxi.
    Yields nothing for the first record of each taxi (no previous point).
    """

    def open(self, runtime_context):
        self.last_lat = runtime_context.get_state(
            ValueStateDescriptor("last_lat", Types.FLOAT())
        )
        self.last_lon = runtime_context.get_state(
            ValueStateDescriptor("last_lon", Types.FLOAT())
        )
        self.overall_distance = runtime_context.get_state(
            ValueStateDescriptor("overall_distance", Types.DOUBLE())
        )

    def process_element(self, record_str, ctx):
        record = json.loads(record_str)
        lat  = record["lat"]
        lon  = record["lon"]
        taxi = record["taxi_id"]

        prev_lat              = self.last_lat.value()
        prev_lon              = self.last_lon.value()
        prev_overall_distance = self.overall_distance.value()

        if prev_lat is not None:
            distance_km      = haversine((prev_lat, prev_lon), (lat, lon))
            overall_distance = (prev_overall_distance or 0) + distance_km

            yield json.dumps({
                "taxi_id":          taxi,
                "timestamp":        record["timestamp"],
                "lat":              lat,
                "lon":              lon,
                "overall_distance": round(overall_distance, 2)
            })

            self.overall_distance.update(overall_distance)

        self.last_lat.update(lat)
        self.last_lon.update(lon)


# ===========================================================================
# Op 5 — Propagate information to dashboard (Nimisha Jethva)
# ===========================================================================
class PropagateInfoToDashboard(ProcessWindowFunction):
    """
    Tumbling 5-second window over ALL taxis (keyed by constant "all").
    Calculates:
      - Amount of all currently driving taxis
      - Overall distance covered by all taxis
    Forwards the aggregated data to the dashboard every 5 seconds.
    """
    def process(self, key, context, elements):
        seen = {}
        for s in elements:
            e = json.loads(s)
            taxi_id = e.get("taxi_id")
            if taxi_id:
                seen[taxi_id] = e

        active_taxis   = len(seen)
        total_distance = sum(
            float(e.get("overall_distance", 0)) for e in seen.values()
        )

        print(f"[Op5] Active taxis: {active_taxis}, Total distance: {total_distance:.2f} km")

        yield json.dumps({
            "type":           "aggregate",
            "active_taxis":   active_taxis,
            "total_distance": round(total_distance, 2),
            "window_end":     context.window().end,
        })


# ===========================================================================
# Op 5b — Propagate location information to dashboard (Nimisha Jethva)
# ===========================================================================
class PropagateLocationToDashboard(ProcessWindowFunction):
    """
    Tumbling 5-second window keyed by taxi_id.
    Forwards the location of each taxi every 5 seconds.
    All location information in between are NOT forwarded to dashboard.
    Only the latest location per taxi in each window is forwarded.
    """
    def process(self, key, context, elements):
        latest    = None
        latest_ts = -1.0

        for s in elements:
            e  = json.loads(s)
            ts = float(e.get("timestamp", 0)) if isinstance(
                e.get("timestamp"), (int, float)) else 0.0
            if ts > latest_ts:
                latest_ts = ts
                latest    = e

        if latest:
            print(f"[Op5b] Taxi {latest['taxi_id']} location: "
                  f"lat={latest.get('lat')}, lon={latest.get('lon')}")
            yield json.dumps({
                "type":      "location_snapshot",
                "taxi_id":   latest["taxi_id"],
                "lat":       latest.get("lat"),
                "lon":       latest.get("lon"),
                "speed":     latest.get("speed", 0),
                "timestamp": latest_ts,
            })


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(4)

    source = (KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BROKER)
        .set_topics(KAFKA_TOPIC)
        .set_group_id("flink-speeding-detector")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build())

    stream = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "Kafka Source"
    )

    # Stateful speed calculation — keyed by taxi_id
    speed_stream = (stream
        .key_by(lambda msg: json.loads(msg)["taxi_id"])
        .process(CalculateSpeedOperator(), output_type=Types.STRING())
    )

    # Each stateful branch needs its own key_by
    avg_speed_stream = (speed_stream
        .key_by(lambda msg: json.loads(msg)["taxi_id"])
        .process(AverageSpeedOperator(), output_type=Types.STRING())
    )

    distance_stream = (speed_stream
        .key_by(lambda msg: json.loads(msg)["taxi_id"])
        .process(CalculateDistanceOperator(), output_type=Types.STRING())
    )

    # ===========================================================================
    # Op 5 — Propagate information to dashboard (Nimisha Jethva)
    # Tumbling 5s window: active taxi count + total distance → dashboard
    # ===========================================================================
    agg_stream = (distance_stream
        .key_by(lambda msg: "all")
        .window(TumblingProcessingTimeWindows.of(Time.seconds(LOCATION_WINDOW_SEC)))
        .process(PropagateInfoToDashboard(), output_type=Types.STRING())
    )

    # ===========================================================================
    # Op 5b — Propagate location to dashboard (Nimisha Jethva)
    # Tumbling 5s window: latest location per taxi → dashboard
    # ===========================================================================
    loc_stream = (speed_stream
        .key_by(lambda msg: json.loads(msg)["taxi_id"])
        .window(TumblingProcessingTimeWindows.of(Time.seconds(LOCATION_WINDOW_SEC)))
        .process(PropagateLocationToDashboard(), output_type=Types.STRING())
    )

    # Print output for feedback
    speed_stream.print()
    avg_speed_stream.print()
    distance_stream.print()
    agg_stream.print()   # Op 5 output
    loc_stream.print()   # Op 5b output

    env.execute("Taxi Speeding Detector")


if __name__ == "__main__":
    main()