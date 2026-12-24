# Design Decisions

Each decision records context, the choice, the evidence, and trade-offs.

## D1. Watermark: 2 minutes
- **Context:** Spark must decide how long to wait for late events before finalizing event-time windows.
- **Evidence:** Stream sample lag (received_at − updated_at): median 3 s, p95 9 s, p99 12 s, max 22 s.
- **Decision:** 2 minutes (~10× p99), leaving headroom for network blips and producer reconnects.
- **Trade-offs:** Longer = more state and later results; at ~50–100 events/sec the state is trivial.
  Buses silent for many minutes are not "late events"; ghost detection handles them separately.

## D2. Kafka partition key: `vehicle_id` (not `route_id`)
- **Context:** Kafka guarantees order only within a partition; the key determines the partition.
- **Evidence:** `remove` events contain only the vehicle ID. Route sizes are skewed (e.g. 15 buses on 116, 1 on many routes).
- **Decision:** Key by `vehicle_id`.
- **Trade-offs:** Preserves per-vehicle ordering (needed for state transitions) and spreads load evenly.
  Spark re-groups by route for bunching, which costs a shuffle but is negligible at this volume.

## D3. Deduplication key: `vehicle_id` + hash of full payload
- **Context:** The stream can contain duplicates from reconnect resets, producer retries, and replays.
- **Evidence:** 342 events repeated `(vehicle_id, updated_at)` but **0 were identical**; 250 differed in
  `current_status` (e.g. `IN_TRANSIT_TO -> STOPPED_AT`). Deduping on `(vehicle_id, updated_at)` would drop arrivals.
- **Decision:** Dedupe on `(vehicle_id, payload_hash)` within the watermark. Break ordering ties on equal
  `updated_at` using the Kafka offset (valid per vehicle because of D2).
- **Trade-offs:** Slightly more compute (hashing) in exchange for never silently dropping real changes.

## D4. Exclude `Shuttle-*` routes from detections
- **Evidence:** `Shuttle-Generic-Blue` had 28 live buses (7.1% of events), null stop/direction, and 0 of 25
  live trips exist in GTFS `trips.txt`.
- **Decision:** Keep in bronze (raw), exclude from silver detections and gold metrics.
- **Trade-offs:** Shuttle reliability is not measured; documented as a limitation.

## D5. Store all timestamps in UTC from silver onward
- **Context:** Source timestamps carry `-05:00` (winter) / `-04:00` (summer) offsets.
- **Decision:** Convert to UTC in silver; convert to Boston time only for display and service-day logic.
- **Trade-offs:** Avoids duplicated/missing hours at DST changes. Service-day logic must still use Boston time.

## D6. Ghost trip definition (provisional, finalized in Phase 6)
- **Grain:** one trip instance = `(trip_id, service_date)`.
- **Rule:** a trip instance is a **silent ghost** if its `trip_id` is never observed in the vehicle feed between
  its scheduled start and its scheduled end + 10 minutes (grace), and it was not announced as cancelled in predictions.
- **Evaluation timing:** decided only after scheduled end + grace (a timer driven by event time), so late-running
  trips are not misclassified.
- **Lineage:** every detection records the GTFS feed version used.
- **Evidence:** A single-moment preview flagged 21/134 (15.7%) trips as unseen; this overcounts because of late trips,
  early trips, cancellations, and the 60-second window.
- **Limitation:** a bus whose tracker fails looks identical to a ghost. Reported as "unobserved trips."
- **Known edge case:** GTFS times are defined as "noon minus 12h" of the service day; midnight-based conversion
  is off by one hour on the two DST changeover days. Handle in Phase 5.

## D7. Local resources: 8 GB MacBook Air (Apple Silicon)
- **Decision:** Spark runs natively (pip), not in Docker. Only Redpanda + Console run in Docker, Redpanda capped at ~1 GB.
  Docker Desktop memory set to 3 GB. Python 3.12 via uv for library compatibility.
- **Trade-offs:** Not representative of production (where broker and compute run on separate machines).

## D8. GTFS join key: `trip_id`
- **Evidence:** 290/290 (100%) live regular-bus trip IDs found in GTFS `trips.txt`.
- **Decision:** Join live data to schedule directly on `trip_id`; no ID mapping needed.
## D9. Gold detections as an idempotent Spark batch job (not streaming)
- **Context:** Ghost detection can only conclude after a trip's full scheduled window + grace; bunching
  compares different vehicles at the same stop.
- **Decision:** `batch/gold_detections.py` recomputes gold from silver + GTFS (createOrReplace), run on demand.
- **Trade-offs:** Not real-time; simple, deterministic and idempotent. A stateful streaming version
  (`transformWithState`) is a stretch goal.

## D10. Dashboard reads exported Parquet extracts, not live Athena
- **Decision:** `dashboard/export_marts.py` exports marts to `dashboard/data/`; Streamlit Cloud serves them.
- **Trade-offs:** Zero AWS cost and no cloud credentials; data is as fresh as the last export.

## D11. One Spark application for bronze + silver
- **Context:** 8 GB laptop; two Spark JVMs plus Docker would not fit.
- **Decision:** `run_pipeline.py` runs all streaming queries in one SparkSession; RocksDB state store for dedup state.

## D12. Coverage-aware ghost evaluation
- **Evidence:** Collection had gaps (nights, restarts). Without accounting for them, every scheduled trip in a
  gap would look like a ghost.
- **Decision:** Detect collection windows from minutes with ≥ 50 events (gaps > 2 min split windows); only trips
  whose window + grace lies inside a collection window are evaluated.

## D13. AWS access: `aws login` for Terraform, scoped IAM user for workloads
- **Context:** New-style AWS account (projects, home region us-east-2 only, Free plan; Organizations would end Free plan credits).
- **Decision:** Terraform uses temporary console credentials via `aws login`; Spark/dbt/replay use a
  least-privilege IAM user whose key was written straight to a CLI profile (never displayed or stored in state).

## D14. Fixed thresholds (documented, tunable)
- On time: −60 s to +360 s. Bunching: actual headway < 25% of scheduled (scheduled ≥ 300 s).
  Ghost grace: 10 min. Arrival match window: ±3 h. Bunching and ghost results should be read with these in mind.