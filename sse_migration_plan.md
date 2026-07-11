

---

# Overall Statistics Operator Plan (Editable Draft)

## Problem to Solve
The dashboard also needs a global summary, not just per-taxi updates. The missing operator should:
- count how many taxis are currently driving,
- aggregate total distance covered by all taxis,
- keep track of each taxi's latest timestamp,
- drop taxis whose last timestamp is older than one hour,
- forward that global snapshot to the dashboard.

## Recommendation
Use a dedicated Flink operator for the overall statistics instead of folding this into `CombineTaxiMetricsOperator`.

Reason:
- `CombineTaxiMetricsOperator` is a per-taxi merge/join step.
- overall statistics are cross-taxi aggregates.
- keeping them separate makes the code easier to reason about and avoids mixing concerns.

## Proposed Implementation Steps

### 1) Define the input for global stats
- Feed the operator from the stream that already contains the fields needed for aggregation.
- Prefer a single source of truth for distance updates so the global totals are not recomputed in multiple places.
- Decide whether the operator should consume:
  - taxi update events after Op5, or
  - the distance stream directly.

	-> Editable choice: [ ] taxi update stream  [x] distance stream

### 2) Maintain global state
- Track the current number of active taxis.
- Track the accumulated distance across all taxis.
- Track the latest timestamp per taxi so old taxis can be evicted.
- Remove taxis whose last seen timestamp is older than 1 hour.
- If needed, track the latest timestamp for the emitted snapshot.
- Use keyed state with a shared key if the operator must run in parallel but still represent one global view.

	-> Editable choice: [ ] singleton/global key  [ ] operator chain only  [ ] other: I am not sure, what this means.

### 3) Decide what “currently driving taxis” means
- Option A: taxis whose most recent timestamp is within the last hour.
- Option B: taxis that are present in the latest in-memory state from the dashboard topic.
- Option C: taxis that emitted a distance event recently enough to still count as active.

	-> Recommended default: Option A, because it matches the one-hour cutoff and is simplest to implement and explain.
	Yes, A pls. Thats what I meant with the one-hour cutoff

### 4) Emit dashboard snapshots
- Build a compact JSON payload for the dashboard API.
- Suggested fields:
  - `nr_active_taxis`
  - `overall_distance`
  - `timestamp`
- Consider including a per-taxi `last_seen` map internally, even if the dashboard only consumes the summary.
- Emit on each relevant update, or on a fixed interval if the dashboard should update less frequently.

	-> Editable choice: [ ] on every update  [ ] every 5s  [ ] other: I don't understand what this means.

### 5) Add a sink or topic for the stats stream
- Publish the global stats to a dedicated Kafka topic later, after the operator behavior is settled.
- For now, keep the sink as a follow-up step so the core timestamp-retention logic can be implemented first.
- When added, let the dashboard API consume that topic and expose it through the stats endpoint and/or SSE.

	-> Editable choice: [x] new Kafka topic  [ ] reuse existing topic  [ ] other: Only edit the job.py for now.

### 6) Wire the dashboard API
- Add in-memory state for the new global stats topic.
- Expose the latest snapshot through the dashboard response path.
- If SSE is in use, stream the global stats as a separate event from per-taxi updates.

### 7) Validate the behavior
- Confirm the count increases when taxis start moving and decreases or resets according to the chosen definition.
- Confirm the total distance matches the sum of incoming taxi distances.
- Confirm the dashboard receives the global stats independently from the per-taxi updates.

## Open Questions for Editing
1. Should “currently driving taxis” mean active in the current window, active since startup, or active according to a heartbeat-like rule?
2. Should the global stats be emitted continuously or only when a taxi update arrives?
3. Should the global statistics use a new Kafka topic or reuse `dashboard_taxi_updates`?
4. Should the dashboard show the global stats in the same panel as per-taxi data or a separate summary card?

## Suggested Minimal Path
If you want the simplest version first, implement:
- a dedicated global-stats operator,
- per-taxi timestamp tracking with a 1-hour eviction rule,
- one new Kafka topic later,
- one dashboard summary card,
- no extra history or smoothing logic.




ADDITIONAL: Can we use the redis data storage, if we add a last_seen timestamp?




Todo 

Backend should only send the most recent

taxis speed alerts stay to long

Stale and outside taxis should be discarded.

