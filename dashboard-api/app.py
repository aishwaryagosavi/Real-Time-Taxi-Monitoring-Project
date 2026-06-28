import asyncio
import json
import time
from typing import Dict, List

from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI
from fastapi import Request
from fastapi.templating import Jinja2Templates

KAFKA_BROKER = "kafka:9092"
TOPIC_UPDATES = "dashboard_taxi_updates"
TOPIC_ALERTS = "dashboard_alerts"

app = FastAPI(title="Taxi Dashboard API")
templates = Jinja2Templates(directory="templates")

taxi_state: Dict[str, Dict] = {}
alerts: List[Dict] = []
aggregate_state = {
    "active_taxis": 0,
    "total_distance": 0.0,
    "last_updated": 0,
}
last_aggregate_emit = 0.0
consumer_task: asyncio.Task | None = None


def update_aggregate_if_needed() -> None:
    global aggregate_state, last_aggregate_emit
    now = time.time()
    if now - last_aggregate_emit < 5:
        return

    total_distance = sum(
        float(item.get("overall_distance", 0) or 0) for item in taxi_state.values()
    )
    aggregate_state = {
        "active_taxis": len(taxi_state),
        "total_distance": round(total_distance, 2),
        "last_updated": int(now),
    }
    last_aggregate_emit = now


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
                update_aggregate_if_needed()
            elif msg.topic == TOPIC_ALERTS:
                alerts.append(payload)
                if len(alerts) > 100:
                    alerts.pop(0)
    finally:
        await consumer.stop()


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
    return templates.TemplateResponse("index.html", {"request": request})


@app.get("/api/taxis")
def get_taxis() -> List[Dict]:
    return list(taxi_state.values())


@app.get("/api/stats")
def get_stats() -> Dict:
    return aggregate_state


@app.get("/api/alerts")
def get_alerts() -> List[Dict]:
    return alerts[-50:]
