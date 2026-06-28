# SSE Migration Plan (Pre-Implementation)

## Goal
Switch dashboard live updates from periodic GET polling to Server-Sent Events (SSE) where it makes sense, specifically for the data currently refreshed every 5 seconds across dashboards.

Also add a placeholder GET endpoint for fetching data for one specific taxi, intended for one dashboard view on demand.

## Current Baseline (Observed)
- Frontend polls every 5 seconds with:
	- `GET /api/taxis`
	- `GET /api/stats`
	- `GET /api/alerts`
- Backend stores in-memory state from Kafka topics:
	- `dashboard_taxi_updates`
	- `dashboard_alerts`

## Proposed Implementation Steps

### 1) Define SSE contract
- Decide stream structure:
	- Option A: one unified SSE endpoint sending all dashboard data in one event payload.
	- Option B: multiple SSE endpoints (stats/taxis/alerts split).
- Define event names and payload schema (example: `snapshot`, `stats`, `alerts`, `heartbeat`, `error`).
- Define emission interval policy:
	- push every 5 seconds (to match current UX),
	- or push on change + periodic heartbeat.

    -> Go with option B, every 5 seconds

### 2) Backend SSE endpoint(s) in FastAPI
- Add SSE route(s), likely under `/api/stream/...`.
- Implement async generator that yields properly formatted SSE messages:
	- `event: <name>`
	- `data: <json-string>`
	- blank line terminator.
- Handle disconnects cleanly (`request.is_disconnected()`).
- Keep GET endpoints initially for backward compatibility during migration.

    -> sounds good

### 3) Data broadcasting strategy
- Choose initial approach:
	- Simple: each client independently reads current in-memory state every 5 seconds.
	- Optimized: shared broadcast queue/topic in app process to avoid repeated work per client.
- Add lightweight heartbeat to keep connections active through proxies.

    -> I don't understand. What is this about?

### 4) Frontend migration (dashboard)
- Replace `setInterval(refresh, 5000)` polling with `EventSource` subscription.
- Update map/stat/alerts rendering from incoming SSE payload(s).
- Add automatic reconnect handling and fallback behavior if stream unavailable. -> omment out for now
- Optional temporary fallback: keep polling only when SSE fails repeatedly. -> no I want a minimal working version that I can understand. So avoid unnecessary features.

### 5) Placeholder endpoint for one taxi
- Add `GET /api/taxis/{taxi_id}` placeholder endpoint.
- Return predictable shape even if implementation is minimal:
	- success payload for existing taxi,
	- clear `404` (or empty object, depending on decision) for missing taxi.
- Keep endpoint focused on one-dashboard on-demand request path.

### 6) Documentation updates
- Update API docs in:
	- root `README.md`
	- `dashboard-api/README.md`
- Document SSE endpoint usage and expected event payloads.
- Mention placeholder status and intended future expansion for per-taxi detail.

### 7) Validation and test checklist
- Verify stream connects and stays open.
- Verify updates appear at required cadence.
- Verify browser refresh/reconnect behavior.
- Verify no duplicate markers/alert artifacts after migration.
- Verify placeholder taxi endpoint behavior for existing and missing IDs.

    -> Let me do these steps, but advise me on how to do them.

## Proposed API Shape (Draft)
- `GET /api/stream/dashboard` (SSE): stream dashboard updates.
- `GET /api/taxis/{taxi_id}` (placeholder): single taxi on demand.
- Keep existing:
	- `GET /api/taxis`
	- `GET /api/stats`
	- `GET /api/alerts`

## Open Questions (Please Edit/Answer)
1. SSE granularity: Do you want one unified stream endpoint or separate streams per widget/data type?
seperate streams
2. Cadence: Should SSE send data strictly every 5 seconds, or send on change with heartbeat?
every 5 seconds
3. Backward compatibility: Should I keep existing polling GET endpoints fully supported after migration, or treat them as temporary fallback only?
yes keep them for now
4. Placeholder endpoint contract: For `GET /api/taxis/{taxi_id}`, do you want:
	 - current latest snapshot only,
	 - or a richer placeholder response shape (e.g., include last alerts, derived stats, history placeholder fields)?
first option is fine for now
5. Missing taxi behavior: Should non-existent taxi return `404`, or `200` with `{ "found": false }`?
yes
6. Dashboard scope: Is the current `index.html` the only dashboard to migrate now, or are additional dashboard clients expected immediately?
no its the only one for now
7. Client strategy: Should frontend include automatic polling fallback if SSE cannot connect, or fail visibly and require manual retry?
- fail visibly. Do not include the old polling anymore.
8. Event naming preference: Any naming convention you want (e.g., `dashboard_snapshot`, `alerts_update`)?
same as before?
9. Connection limits: Any expected high number of concurrent clients that should influence the backend strategy now?
no, ignore for now
10. Should the placeholder taxi endpoint include input validation constraints on `taxi_id` format now, or keep permissive for now?
sure, but keep it simple

## Next Step
After you edit this file with decisions, I will implement based on your finalized choices.
