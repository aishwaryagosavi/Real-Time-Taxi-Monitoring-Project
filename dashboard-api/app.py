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
cleanup_state = {
    "stale_taxis": 0,
    "outside_taxis": 0,
}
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


def prune_inactive_or_outside_taxis(now: float | None = None) -> Dict[str, int]:
    global taxi_state

    current_time = now if now is not None else get_simulated_now()
    stale_removed = 0
    outside_removed = 0

    for taxi_id, taxi in list(taxi_state.items()):
        if taxi.get("left"):
            outside_removed += 1
            taxi_state.pop(taxi_id, None)
            continue

        if current_time is None:
            continue

        taxi_timestamp = parse_timestamp_seconds(taxi.get("timestamp"))
        stale_threshold = current_time - STALE_TAXI_TIMEOUT_SEC
        if taxi_timestamp is not None and taxi_timestamp < stale_threshold:
            stale_removed += 1
            taxi_state.pop(taxi_id, None)

    return {
        "stale_taxis": stale_removed,
        "outside_taxis": outside_removed,
    }


def update_aggregate_if_needed(cleanup_counts: Dict[str, int] | None = None, now: float | None = None) -> None:
    global aggregate_state, last_aggregate_emit, cleanup_state
    if cleanup_counts is not None:
        cleanup_state = cleanup_counts
    elif now is None:
        return

    total_distance = sum(
        float(item.get("overall_distance", 0) or 0) for item in taxi_state.values()
    )
    aggregate_state = {
        "active_taxis": len(taxi_state),
        "stale_taxis": cleanup_state["stale_taxis"],
        "outside_taxis": cleanup_state["outside_taxis"],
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
        cleanup_counts = prune_inactive_or_outside_taxis(simulated_now)
        update_aggregate_if_needed(cleanup_counts, wall_clock_now)

        payload = {
            "taxis": list(taxi_state.values()),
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
