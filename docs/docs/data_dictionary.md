# Data Dictionary

## MBTA V3 API — `/vehicles` (bus, route_type 3)

Profiled 2026-12-21: 622 buses at 18:09 EST, 317 at 21:17 EST.

| Field | Type | Example | Notes |
|---|---|---|---|
| `id` | string | `y1309` | Stable vehicle ID. Kafka partition key. |
| `attributes.label` | string | `1309` | Fleet number painted on the bus. |
| `attributes.updated_at` | ISO-8601 with offset | `2026-12-21T18:09:51-05:00` | **Event time** (when the bus reported). Normalized to UTC in silver. Not unique per vehicle: stop fields can change without it changing. |
| `attributes.latitude` / `longitude` | float | `42.344749` | Changes in ~73% of updates. |
| `attributes.bearing` | int, nullable | `90` | Null for ~16% of vehicles. |
| `attributes.speed` | null | `null` | Always null for buses. Dropped in silver. |
| `attributes.current_status` | enum | `STOPPED_AT` | `STOPPED_AT` or `IN_TRANSIT_TO` observed. Transition to `STOPPED_AT` = arrival signal. |
| `attributes.current_stop_sequence` | int, nullable | `1` | Position within the trip. Null for shuttles. |
| `attributes.direction_id` | 0/1, nullable | `1` | Null for shuttles. |
| `attributes.occupancy_status` | enum, nullable | `MANY_SEATS_AVAILABLE` | Not used in MVP. |
| `attributes.revenue` | enum | `REVENUE` | All 622 sampled were `REVENUE`; filter kept defensively. |
| `attributes.carriages` | array | `[]` | Rail only. Dropped. |
| `relationships.route.data.id` | string | `742` (SL2) | `Shuttle-*` routes excluded from detections. |
| `relationships.trip.data.id` | string | `80641478` | Join key to GTFS `trips.txt`. 100% match for regular buses. |
| `relationships.stop.data.id` | string, nullable | `30250` | Null for shuttles. |

## Streaming events (SSE, `Accept: text/event-stream`)

| Event | Payload | Notes |
|---|---|---|
| `reset` | List of all current vehicles | Sent on connect. Re-sent on reconnect, producing duplicates downstream. |
| `add` | One vehicle | Vehicle started reporting (typically starting service). |
| `update` | One vehicle | ~46/sec at 21:17 with ~310 buses; ~1 per bus every 6.5 s. |
| `remove` | `{id, type}` only | **No timestamp.** Only processing time is available. Weak signal; not proof a trip ended. |

Observed: median lag 3 s, p95 9 s, p99 12 s, max 22 s. 0 out-of-order events in sample.
342 events (12.7%) shared `(vehicle_id, updated_at)` with a previous event; 0 were exact duplicates.

## Producer envelope (our format)

| Field | Notes |
|---|---|
| `event` | SSE event type. |
| `received_at` | **Processing time**, UTC, set by our code on receipt. |
| `data` | Untouched MBTA payload. |

## GTFS static (feed "Winter 2027, version D", valid 2026-12-10 to 2027-04-03)

| File | Rows | Used for |
|---|---|---|
| `routes.txt` | 398 | Route type filter (3 = bus); shuttle exclusion. |
| `trips.txt` | 167,530 | Scheduled trips; `trip_id` join key; `service_id`. |
| `stop_times.txt` | 4,417,634 | First departure / last arrival per trip; per-stop scheduled times. Times can exceed 24:00:00. |
| `stops.txt` | 10,336 | Stop lat/lon for census tract join (Phase 9). |
| `calendar.txt` | 171 | Weekly service patterns. |
| `calendar_dates.txt` | 236 | Date exceptions (1 = added, 2 = removed), e.g. holidays. |
| `feed_info.txt` | 1 | Feed version, recorded on every ghost detection for lineage. |

`Shuttle-Generic-Blue` exists in `routes.txt` but its live trips (e.g. `BL-128921621`) are not in `trips.txt`.