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
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Taxi Fleet Monitoring</title>
<link rel="stylesheet" href="https://cdnjs.cloudflare.com/ajax/libs/leaflet/1.9.4/leaflet.min.css"/>
<script src="https://cdnjs.cloudflare.com/ajax/libs/leaflet/1.9.4/leaflet.min.js"></script>
<style>
  * { box-sizing: border-box; margin: 0; padding: 0; }

  body {
    font-family: Arial, sans-serif;
    background: #fff;
    color: #222;
    display: flex;
    flex-direction: column;
    height: 100vh;
    overflow: hidden;
  }

  /* ── Header ── */
  .header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 12px 20px;
    border-bottom: 1px solid #ddd;
    flex-shrink: 0;
  }
  .header h1 { font-size: 18px; font-weight: 600; color: #222; }
  .header-meta { font-size: 12px; color: #888; }
  #last-updated { font-weight: 600; color: #444; }

  /* ── Map ── */
  #map { flex: 1; width: 100%; min-height: 0; }

  /* ── Bottom bar ── */
  .bottom-bar {
    display: grid;
    grid-template-columns: 1fr 1fr 1fr;
    border-top: 1px solid #ddd;
    flex-shrink: 0;
  }

  .bottom-section {
    padding: 14px 20px;
  }
  .bottom-section:not(:last-child) { border-right: 1px solid #ddd; }

  .section-label  { font-size: 12px; color: #888; margin-bottom: 2px; text-transform: uppercase; letter-spacing: .04em; }
  .section-value  { font-size: 22px; font-weight: 700; color: #222; margin-bottom: 10px; }
  .section-title  { font-size: 13px; font-weight: 600; color: #222; margin-bottom: 6px; }

  .alert-list { list-style: disc; padding-left: 18px; max-height: 80px; overflow-y: auto; }
  .alert-list li { font-size: 12px; color: #333; line-height: 1.7; }
  .empty-note { font-size: 12px; color: #bbb; }

  /* ── Status dot ── */
  .dot {
    display: inline-block;
    width: 8px; height: 8px;
    border-radius: 50%;
    background: #22c55e;
    margin-right: 5px;
    animation: pulse 2s infinite;
  }
  @keyframes pulse {
    0%, 100% { opacity: 1; }
    50%       { opacity: .4; }
  }
</style>
</head>
<body>

<div class="header">
  <h1>🚕 Taxi Fleet Monitoring</h1>
  <div class="header-meta">
    <span class="dot"></span>Live &nbsp;·&nbsp; Updated <span id="last-updated">—</span>
  </div>
</div>

<div id="map"></div>

<div class="bottom-bar">
  <!-- Stats -->
  <div class="bottom-section">
    <div class="section-label">Active taxis</div>
    <div class="section-value" id="stat-taxis">—</div>
    <div class="section-label">Total fleet distance</div>
    <div class="section-value" id="stat-dist">—</div>
  </div>

  <!-- Alerts col 1: zone-type -->
  <div class="bottom-section">
    <div class="section-title">Area violations</div>
    <ul class="alert-list" id="list-zone">
      <li class="empty-note" style="list-style:none;padding-left:0">No violations</li>
    </ul>
  </div>

  <!-- Alerts col 2: speed-type -->
  <div class="bottom-section">
    <div class="section-title">Speeding incidents</div>
    <ul class="alert-list" id="list-speed">
      <li class="empty-note" style="list-style:none;padding-left:0">No incidents</li>
    </ul>
  </div>
</div>

<script>
// ─────────────────────────────────────────────
// Map — centered on Forbidden City, Beijing
// ─────────────────────────────────────────────
const map = L.map("map").setView([39.9163, 116.3972], 11);

L.tileLayer("https://{s}.basemaps.cartocdn.com/rastertiles/voyager/{z}/{x}/{y}{r}.png", {
  attribution: "© OpenStreetMap contributors © CARTO",
  maxZoom: 18,
}).addTo(map);

// 10 km warning zone
L.circle([39.9163, 116.3972], {
  radius: 10000,
  color: "#3b82f6", weight: 1.5, dashArray: "5,5",
  fillColor: "#3b82f6", fillOpacity: 0.04,
}).addTo(map);

// 15 km outer boundary
L.circle([39.9163, 116.3972], {
  radius: 15000,
  color: "#ef4444", weight: 1.5, dashArray: "4,4",
  fillColor: "#ef4444", fillOpacity: 0.03,
}).addTo(map);

L.marker([39.9163, 116.3972], {
  icon: L.divIcon({
    className: "",
    html: "<div style='font-size:11px;background:rgba(255,255,255,0.85);padding:2px 6px;border-radius:3px;border:1px solid #ccc;white-space:nowrap'>Forbidden City</div>",
    iconAnchor: [40, 10],
  }),
}).addTo(map);

// ─────────────────────────────────────────────
// Taxi markers  (keyed by taxi_id)
// ─────────────────────────────────────────────
const markers = {};

function taxiIcon(speed) {
  const fast = parseFloat(speed) > 50;
  return L.divIcon({
    className: "",
    html: `<div style="font-size:20px;filter:${fast ? "hue-rotate(180deg)" : "none"}">🚕</div>`,
    iconSize: [24, 24],
    iconAnchor: [12, 12],
  });
}

function upsertMarker(t) {
  // Backend field names: lat, lon (not lng), overall_distance, average_speed
  const lat  = parseFloat(t.lat);
  const lon  = parseFloat(t.lon);          // ← matches backend "lon"
  const spd  = parseFloat(t.speed)         || 0;
  const dist = parseFloat(t.overall_distance) || 0;   // ← matches backend field
  const avg  = parseFloat(t.average_speed)    || 0;

  if (isNaN(lat) || isNaN(lon)) return;

  const tip = `<b>Taxi ${t.taxi_id}</b><br>
    Speed: ${spd.toFixed(1)} km/h<br>
    Avg speed: ${avg.toFixed(1)} km/h<br>
    Distance: ${dist.toFixed(2)} km<br>
    ${t.timestamp ? "Time: " + t.timestamp : ""}`;

  if (markers[t.taxi_id]) {
    markers[t.taxi_id].setLatLng([lat, lon]);
    markers[t.taxi_id].setIcon(taxiIcon(spd));
    markers[t.taxi_id].bindTooltip(tip, { sticky: true });
  } else {
    markers[t.taxi_id] = L.marker([lat, lon], { icon: taxiIcon(spd) })
      .addTo(map)
      .bindTooltip(tip, { sticky: true });
  }
}

function removeStaleMarkers(activeTaxiIds) {
  const activeSet = new Set(activeTaxiIds);
  Object.keys(markers).forEach(id => {
    if (!activeSet.has(id)) {
      map.removeLayer(markers[id]);
      delete markers[id];
    }
  });
}

// ─────────────────────────────────────────────
// Alert lists
// Rebuilt fresh from the backend's current alert window every poll
// (backend only keeps the last 50, so we mirror that rather than
// accumulating every alert ever seen, which would grow forever).
// Deduplicated per taxi_id+type, keeping the most recent reading.
// ─────────────────────────────────────────────
function renderAlerts(alerts) {
  const seenZone  = new Map(); // key: `${taxi_id}::${type}` -> display label
  const seenSpeed = new Map();

  alerts.forEach(a => {
    // Backend (generate_alert in job.py) emits: { taxi_id, speed, distance_from_center, alerts: [...] }
    // "alerts" is a list because a single record can trip more than one condition at once
    // (e.g. speeding AND outside the warning radius in the same tick).
    const types = Array.isArray(a.alerts) && a.alerts.length
      ? a.alerts
      : [(a.kind || a.type || "").toUpperCase()].filter(Boolean); // fallback for older payload shape

    types.forEach(rawType => {
      const type = (rawType || "").toUpperCase();
      const key = `${a.taxi_id}::${type}`;

      if (type.includes("SPEED")) {
        const speed = a.speed != null ? `${parseFloat(a.speed).toFixed(1)} km/h` : "";
        seenSpeed.set(key, `Taxi ${a.taxi_id} — speeding${speed ? " at " + speed : ""}`);
      } else if (type.includes("AREA") || type.includes("ZONE")) {
        const dist = a.distance_from_center != null ? `${parseFloat(a.distance_from_center).toFixed(1)} km` : "";
        const label = type.includes("EXIT") ? "left monitored area" : "near area boundary";
        seenZone.set(key, `Taxi ${a.taxi_id} — ${label}${dist ? " (" + dist + " from center)" : ""}`);
      } else if (type) {
        // Unrecognized alert type — still surface it rather than silently dropping it
        seenZone.set(key, `Taxi ${a.taxi_id} — ${type}`);
      }
    });
  });

  fillList("list-zone",  [...seenZone.values()],  "No violations");
  fillList("list-speed", [...seenSpeed.values()], "No incidents");
}

function fillList(elementId, items, emptyMsg) {
  const ul = document.getElementById(elementId);
  if (items.length === 0) {
    ul.innerHTML = `<li class="empty-note" style="list-style:none;padding-left:0">${emptyMsg}</li>`;
    return;
  }
  ul.innerHTML = "";
  items.forEach(text => {
    const li = document.createElement("li");
    li.textContent = text;
    ul.appendChild(li);
  });
}

// ─────────────────────────────────────────────
// Polling — fetches /api/taxis, /api/stats, /api/alerts every 5 s
// Mirrors the backend's own 5-second aggregate cadence
// ─────────────────────────────────────────────
async function refresh() {
  try {
    const [taxisRes, statsRes, alertsRes] = await Promise.all([
      fetch("/api/taxis"),
      fetch("/api/stats"),
      fetch("/api/alerts"),
    ]);

    const taxis  = await taxisRes.json();
    const stats  = await statsRes.json();
    const alerts = await alertsRes.json();

    // Stats bar
    document.getElementById("stat-taxis").textContent = stats.active_taxis ?? "—";
    document.getElementById("stat-dist").textContent  =
      stats.total_distance != null ? stats.total_distance.toFixed(2) + " km" : "—";
    document.getElementById("last-updated").textContent =
      stats.last_updated ? new Date(stats.last_updated * 1000).toLocaleTimeString() : "—";

    // Map markers
    taxis.forEach(upsertMarker);
    removeStaleMarkers(taxis.map(t => t.taxi_id));

    // Alerts
    renderAlerts(alerts);

  } catch (err) {
    console.error("Refresh failed:", err);
  }
}

refresh();
setInterval(refresh, 5000);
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
