import asyncio
import json
from datetime import datetime
from typing import Dict, List, AsyncGenerator

from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI
from fastapi import Request
from fastapi.templating import Jinja2Templates
from fastapi.responses import StreamingResponse, JSONResponse

KAFKA_BROKER = "kafka:9092"
TOPIC_UPDATES = "dashboard_taxi_updates"
TOPIC_ALERTS = "dashboard_alerts"
STALE_TAXI_TIMEOUT_SEC = 20 * 60

app = FastAPI(title="Taxi Dashboard API")
templates = Jinja2Templates(directory="templates")

taxi_state: Dict[str, Dict] = {}
alerts: List[Dict] = []
stale_taxi_ids: set[str] = set()
outside_taxi_ids: set[str] = set()
aggregate_state = {
    "active_taxis": 0,
    "stale_taxis": 0,
    "outside_taxis": 0,
    "total_distance": 0.0,
    "last_updated": 0,
}
last_aggregate_emit = 0.0
consumer_task: asyncio.Task | None = None


def parse_timestamp_seconds(raw_timestamp): # why is this so long? The format should always be the same. Do you need to see what it looks like or do you know that already?
    if raw_timestamp is None or raw_timestamp == "":
        return None

    if isinstance(raw_timestamp, (int, float)):
        return float(raw_timestamp if raw_timestamp < 1e12 else raw_timestamp / 1000.0)

    text = str(raw_timestamp).strip()
    if not text:
        return None

    if text.isdigit():
        numeric_value = float(text)
        return numeric_value if numeric_value < 1e12 else numeric_value / 1000.0

    normalized_text = text if "T" in text else text.replace(" ", "T")
    try:
        return datetime.fromisoformat(normalized_text).timestamp()
    except ValueError:
        return None


def get_simulated_now() -> float | None:
    timestamps = [
        parse_timestamp_seconds(taxi.get("timestamp"))
        for taxi in taxi_state.values()
    ]
    valid_timestamps = [timestamp for timestamp in timestamps if timestamp is not None]
    return max(valid_timestamps) if valid_timestamps else None


def refresh_taxi_classification(now: float | None = None) -> Dict[str, int]:
    global taxi_state, stale_taxi_ids, outside_taxi_ids

    current_time = now if now is not None else get_simulated_now()
    stale_threshold = current_time - STALE_TAXI_TIMEOUT_SEC if current_time is not None else None

    for taxi_id, taxi in taxi_state.items():
        if taxi.get("left"):
            outside_taxi_ids.add(taxi_id)
            stale_taxi_ids.discard(taxi_id)
            taxi["outside"] = True
            taxi["stale"] = False
            continue

        outside_taxi_ids.discard(taxi_id)

        if current_time is None:
            taxi["outside"] = False
            taxi["stale"] = taxi_id in stale_taxi_ids
            continue

        taxi_timestamp = parse_timestamp_seconds(taxi.get("timestamp"))
        is_stale = taxi_timestamp is not None and taxi_timestamp < stale_threshold
        if is_stale:
            stale_taxi_ids.add(taxi_id)
        else:
            stale_taxi_ids.discard(taxi_id)

        taxi["outside"] = False
        taxi["stale"] = is_stale

    return {
        "stale_taxis": len(stale_taxi_ids),
        "outside_taxis": len(outside_taxi_ids),
    }


def update_aggregate_if_needed(now: float | None = None) -> None:
    global aggregate_state, last_aggregate_emit
    if now is None:
        return

    total_distance = sum(
        float(item.get("overall_distance", 0) or 0) for item in taxi_state.values()
    )
    aggregate_state = {
        "active_taxis": max(0, len(taxi_state) - len(stale_taxi_ids) - len(outside_taxi_ids)),
        "stale_taxis": len(stale_taxi_ids),
        "outside_taxis": len(outside_taxi_ids),
        "total_distance": round(total_distance, 2),
        "last_updated": int(now) if now is not None else 0,
    }
    last_aggregate_emit = now if now is not None else last_aggregate_emit


async def consume_kafka() -> None:
    consumer = AIOKafkaConsumer(
        TOPIC_UPDATES,
        TOPIC_ALERTS,
        bootstrap_servers=KAFKA_BROKER,
        group_id="dashboard-api-group",
        auto_offset_reset="earliest",
    )

    while True:
        try:
            await consumer.start()
            break
        except Exception:
            await asyncio.sleep(3)

    try:
        async for msg in consumer:
            try:
                payload = json.loads(msg.value.decode("utf-8"))
            except Exception:
                continue

            if msg.topic == TOPIC_UPDATES:
                taxi_state[payload["taxi_id"]] = payload
            elif msg.topic == TOPIC_ALERTS:
                alerts.append(payload)
                if len(alerts) > 100:
                    alerts.pop(0)
    finally:
        await consumer.stop()


async def sse_dashboard_generator(request: Request) -> AsyncGenerator[str, None]:
    """Async generator yielding SSE-formatted dashboard snapshots every 5s."""
    # Send one immediate snapshot on connect
    while True:
        if await request.is_disconnected():
            break

        simulated_now = get_simulated_now()
        wall_clock_now = datetime.now().timestamp()
        refresh_taxi_classification(simulated_now)
        update_aggregate_if_needed(wall_clock_now)

        visible_taxis = [
            taxi
            for taxi in taxi_state.values()
            if not taxi.get("stale") and not taxi.get("outside")
        ]

        payload = {
            "taxis": visible_taxis,
            "stats": aggregate_state,
            "alerts": alerts[-50:],
            "server_time": int(wall_clock_now),
        }

        # SSE frame (simple): data: <json>\n\n
        try:
            yield f"data: {json.dumps(payload)}\n\n"
        except Exception:
            # If serialization or sending fails, break the loop
            break

        # wait ~5s before next snapshot
        try:
            await asyncio.sleep(5)
        except asyncio.CancelledError:
            break


@app.get("/api/stream/dashboard")
async def stream_dashboard(request: Request) -> StreamingResponse:
    headers = {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
    }
    return StreamingResponse(
        sse_dashboard_generator(request), media_type="text/event-stream", headers=headers
    )


@app.get("/api/taxis/{taxi_id}")
def get_taxi(taxi_id: str):
    taxi = taxi_state.get(taxi_id)
    if taxi is None:
        return JSONResponse(status_code=404, content={"detail": "taxi not found"})
    return taxi


@app.on_event("startup")
async def startup_event() -> None:
    global consumer_task
    consumer_task = asyncio.create_task(consume_kafka())


@app.on_event("shutdown")
async def shutdown_event() -> None:
    global consumer_task
    if consumer_task:
        consumer_task.cancel()
        try:
            await consumer_task
        except asyncio.CancelledError:
            pass


@app.get("/")
def index(request: Request):
    return templates.TemplateResponse(request, "index.html", {"request": request})
