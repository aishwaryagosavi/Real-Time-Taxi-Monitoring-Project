import asyncio
import json
import time
from typing import Dict, List

from aiokafka import AIOKafkaConsumer
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

KAFKA_BROKER = "kafka:9092"
TOPIC_UPDATES = "dashboard_taxi_updates"
TOPIC_ALERTS = "dashboard_alerts"

app = FastAPI(title="Taxi Dashboard API")

INDEX_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Taxi Dashboard</title>
  <style>
    body { font-family: Arial, sans-serif; margin: 24px; }
    table { width: 100%; border-collapse: collapse; margin-top: 16px; }
    th, td { border: 1px solid #ddd; padding: 8px; text-align: left; }
    th { background: #f5f5f5; }
    tr:nth-child(even) { background: #fbfbfb; }
    .summary { display: flex; gap: 24px; margin-bottom: 16px; flex-wrap: wrap; }
    .summary div { background: #f5f5f5; border-radius: 6px; padding: 10px 16px; }
    .summary strong { display: block; font-size: 1.3em; }
    .summary span { font-size: 0.82em; color: #666; }
    h2 { margin: 28px 0 0; font-size: 1.1em; }
    #alerts-list { list-style: none; padding: 0; margin: 10px 0 0; }
    #alerts-list li {
      display: flex; align-items: flex-start; gap: 10px;
      padding: 9px 12px; border-radius: 6px; margin-bottom: 6px;
      font-size: 0.9em; background: #fff8f0; border-left: 4px solid #e07b00;
    }
    #alerts-list li .al-time { color: #888; font-size: 0.82em; white-space: nowrap; margin-top: 2px; }
    #alerts-list li .al-body { flex: 1; }
    #alerts-list li .al-taxi { font-weight: bold; color: #b85c00; }
    #alerts-list.empty::after { content: "No alerts"; color: #aaa; font-size: 0.9em; display: block; padding: 8px 0; }
    .badge { display: inline-block; background: #e07b00; color: #fff; border-radius: 10px; font-size: 0.75em; padding: 1px 7px; margin-left: 6px; vertical-align: middle; }
  </style>
</head>
<body>
  <h1>Taxi Dashboard</h1>

  <div class="summary" id="summary">
    <div><strong>–</strong><span>Active taxis</span></div>
    <div><strong>–</strong><span>Total distance (km)</span></div>
    <div><strong>–</strong><span>Last updated</span></div>
  </div>

  <table>
    <thead>
      <tr>
        <th>Taxi ID</th><th>Timestamp</th><th>Latitude</th><th>Longitude</th>
        <th>Speed (km/h)</th><th>Avg Speed (km/h)</th><th>Distance (km)</th>
      </tr>
    </thead>
    <tbody id="taxi-table-body"></tbody>
  </table>

  <h2>Alerts <span id="alert-badge" class="badge" style="display:none"></span></h2>
  <ul id="alerts-list" class="empty"></ul>

  <script>
    function fmtTime(ts) {
      if (!ts) return '–';
      return new Date(ts * 1000).toLocaleTimeString();
    }

    function renderAlerts(alerts) {
      const list = document.getElementById('alerts-list');
      const badge = document.getElementById('alert-badge');

      if (!alerts || alerts.length === 0) {
        list.innerHTML = '';
        list.classList.add('empty');
        badge.style.display = 'none';
        return;
      }

      list.classList.remove('empty');
      badge.style.display = '';
      badge.textContent = alerts.length;

      const shown = [...alerts].reverse();
      list.innerHTML = shown.map(a => {
        const time = a.timestamp ? fmtTime(a.timestamp) : (a.time || '');
        const taxi = a.taxi_id ? `<span class="al-taxi">${a.taxi_id}</span>` : '';
        const msg = a.message || a.msg || JSON.stringify(a);
        return `<li>
          <div class="al-body">${taxi}${taxi ? ' — ' : ''}${msg}</div>
          ${time ? `<div class="al-time">${time}</div>` : ''}
        </li>`;
      }).join('');
    }

    async function refreshData() {
      try {
        const [statsRes, taxisRes, alertsRes] = await Promise.all([
          fetch('/api/stats'),
          fetch('/api/taxis'),
          fetch('/api/alerts'),
        ]);
        const stats = await statsRes.json();
        const taxis = await taxisRes.json();
        const alerts = await alertsRes.json();

        const summaryEl = document.getElementById('summary');
        summaryEl.innerHTML = `
          <div><strong>${stats.active_taxis ?? '–'}</strong><span>Active taxis</span></div>
          <div><strong>${stats.total_distance != null ? stats.total_distance.toFixed(2) : '–'}</strong><span>Total distance (km)</span></div>
          <div><strong>${stats.last_updated ? fmtTime(stats.last_updated) : '–'}</strong><span>Last updated</span></div>
        `;

        const body = document.getElementById('taxi-table-body');
        body.innerHTML = '';
        taxis.sort((a, b) => a.taxi_id.localeCompare(b.taxi_id));
        for (const taxi of taxis) {
          const row = document.createElement('tr');
          row.innerHTML = `
            <td>${taxi.taxi_id}</td>
            <td>${taxi.timestamp || ''}</td>
            <td>${taxi.lat ?? ''}</td>
            <td>${taxi.lon ?? ''}</td>
            <td>${taxi.speed ?? ''}</td>
            <td>${taxi.average_speed ?? ''}</td>
            <td>${taxi.overall_distance ?? ''}</td>
          `;
          body.appendChild(row);
        }

        renderAlerts(alerts);
      } catch (err) {
        console.error('Failed to refresh dashboard', err);
      }
    }

    refreshData();
    setInterval(refreshData, 5000);
  </script>
</body>
</html>"""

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


@app.get("/", response_class=HTMLResponse)
def index() -> HTMLResponse:
    return HTMLResponse(INDEX_HTML)


@app.get("/api/taxis")
def get_taxis() -> List[Dict]:
    return list(taxi_state.values())


@app.get("/api/stats")
def get_stats() -> Dict:
    return aggregate_state


@app.get("/api/alerts")
def get_alerts() -> List[Dict]:
    return alerts[-50:]
