import json
from collections import Counter
from datetime import datetime
from statistics import median, quantiles

PATH = "data/samples/vehicles_stream.jsonl"

# Load every event (one JSON object per line)
events = []
with open(PATH) as f:
    for line in f:
        events.append(json.loads(line))

# add/update events carry a full vehicle record; reset and remove don't
changes = [e for e in events if e["event"] in ("add", "update")]


def event_time(e):
    return datetime.fromisoformat(e["data"]["attributes"]["updated_at"])


def received_time(e):
    return datetime.fromisoformat(e["received_at"])


def flat(e):
    """One vehicle's attributes plus its stop and trip IDs, in a flat dict."""
    d = dict(e["data"]["attributes"])
    rel = e["data"]["relationships"]
    d["stop_id"] = (rel["stop"]["data"] or {}).get("id")
    d["trip_id"] = (rel["trip"]["data"] or {}).get("id")
    d["route_id"] = (rel["route"]["data"] or {}).get("id")
    return d


# 1. Throughput and size
duration = (received_time(events[-1]) - received_time(events[0])).total_seconds()
rate = len(changes) / duration
avg_bytes = sum(len(json.dumps(e["data"])) for e in changes) / len(changes)
mb_per_hour = rate * 3600 * avg_bytes / 1_000_000
print(f"add/update events: {len(changes)} over {duration:.0f}s -> {rate:.1f}/sec")
print(f"Average payload: {avg_bytes:.0f} bytes -> about {mb_per_hour:.0f} MB/hour of raw JSON")

# 2. Updates per vehicle
per_vehicle = Counter(e["data"]["id"] for e in changes)
print(f"\nDistinct vehicles: {len(per_vehicle)}")
print(f"Updates per vehicle -> median {median(per_vehicle.values())}, max {max(per_vehicle.values())}")

# 3. Exact duplicates: same vehicle + same event time
keys = Counter((e["data"]["id"], e["data"]["attributes"]["updated_at"]) for e in changes)
dupes = sum(count - 1 for count in keys.values() if count > 1)
print(f"\nDuplicate (vehicle_id, updated_at) events: {dupes} ({dupes / len(changes):.1%})")

# 4. Out-of-order: did a vehicle's event time ever go backwards?
latest = {}
out_of_order = 0
for e in changes:
    vid = e["data"]["id"]
    ts = event_time(e)
    if vid in latest and ts < latest[vid]:
        out_of_order += 1
    latest[vid] = max(ts, latest.get(vid, ts))
print(f"Out-of-order events: {out_of_order}")

# 5. Lag = processing time - event time
lags = [(received_time(e) - event_time(e)).total_seconds() for e in changes]
pct = quantiles(lags, n=100)
print(
    f"\nLag seconds -> median {median(lags):.0f}, p95 {pct[94]:.0f}, "
    f"p99 {pct[98]:.0f}, max {max(lags):.0f}"
)

# 6. What changes between consecutive updates of the same vehicle?
previous = {}
changed_fields = Counter()
nothing_changed = 0
for e in changes:
    vid = e["data"]["id"]
    current = flat(e)
    if vid in previous:
        diff = [k for k in current if k != "updated_at" and current[k] != previous[vid].get(k)]
        if diff:
            changed_fields.update(diff)
        else:
            nothing_changed += 1
    previous[vid] = current
print(f"\nUpdates where nothing but updated_at changed: {nothing_changed}")
print("Fields that changed most often:", changed_fields.most_common(8))

# 7. Shuttle share
shuttle = sum(1 for e in changes if (flat(e)["route_id"] or "").startswith("Shuttle-"))
print(f"\nShuttle events: {shuttle} ({shuttle / len(changes):.1%} of add/update)")