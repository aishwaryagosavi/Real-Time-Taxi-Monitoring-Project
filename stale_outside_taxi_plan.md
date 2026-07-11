# Stale / Outside Taxi Cleanup Plan (Minimal)

Goal: remove taxis from dashboard state when they are stale (>20 minutes without updates) or outside the 15 km radius, so they no longer count as active and their marker/trail disappear.

## Proposed minimal approach

Do this in one backend function in `dashboard-api/app.py` and keep frontend changes tiny.

1. Add one cleanup function in `app.py`
- Name idea: `prune_inactive_or_outside_taxis()`.
- Inputs: current taxi state + optional simulated "now".
- Rule A (stale): taxi timestamp older than 20 minutes compared to simulated now.
- Rule B (outside): `left == True`.
- Action: remove matching taxis from `taxi_state`.
- Output: counters for current snapshot, e.g. `{active, stale_removed, outside_removed}`.

2. Use simulated time for staleness
- Compute "now" as max taxi timestamp currently in `taxi_state` (fallback to server time only if unavailable).
- This avoids wrong stale detection when replaying historical data.

3. Update aggregate stats in one place
- Keep `update_aggregate_if_needed()` but make it use the cleanup result:
  - `active_taxis` = remaining taxis in state.
  - Add `stale_taxis` (recently pruned by stale rule).
  - Add `outside_taxis` (recently pruned by outside rule).
  - Keep `total_distance` from remaining active taxis only.

4. Call cleanup at snapshot cadence
- Call cleanup right before SSE payload emit (inside generator loop), so map/list are always clean even if no new messages arrive for a while.
- Optional (still minimal): also call once after each update message in Kafka consumer.

5. Minimal frontend display tweak
- In stats panel under Active taxis value, show a small line:
  - `stale: X · outside: Y`
- No marker/trail deletion logic changes needed: existing `removeStaleMarkers(...)` already removes markers and trails for taxis absent from payload.

## Why this is minimal

- Single cleanup function owns prune rules.
- Existing data flow remains unchanged (Kafka -> app state -> SSE -> map).
- Frontend already deletes markers/trails for taxis removed from backend payload.

## What you might be missing (important decisions)

1. Counter semantics
- Do you want `stale_taxis` / `outside_taxis` to mean:
  - removed in this snapshot only, or
  - cumulative since app start?
- Minimal implementation should use "removed in current snapshot" to avoid extra state. 
removed in this snapshot only

2. Boundary precedence
- If a taxi is both stale and outside, count it in one bucket only (recommend: outside first, then stale).
sure

3. Timestamp parsing consistency
- Ensure cleanup uses the same timestamp parser behavior as frontend (`ISO`, unix seconds/ms).
sure

4. Detail endpoint behavior
- `/api/taxis/{id}` should return 404 after prune (already true if removed from `taxi_state`).
ok

## Acceptance criteria

- Taxi with no update for >20 min is absent from SSE `taxis` list.
- Taxi with `left=true` (or distance >15 km) is absent from SSE `taxis` list immediately.
- `stats.active_taxis` excludes pruned taxis.
- UI removes marker and trail for pruned taxis.
- UI shows small stale/outside counters under active taxis.

## Edit checklist (for you)

- [y] Keep function name `prune_inactive_or_outside_taxis` or rename?
- [y] Use simulated time first for stale checks?
- [ ] Outside rule: `left` only, or `left OR distance > 15`? left only should work right?
- [ ] Counter mode: snapshot-only or cumulative?  snapshot-only
- [ ] Call cleanup only in SSE loop, or also after each Kafka update? SSE loop


What happens if cars show up again after pruning. They should be reintroduced the same as before but they should be deleted from the stale or left count. Therefore we need to keep a list with taxi id's for this. Also consider what happens if a taxi is stale and left the area and one of the two is changed.