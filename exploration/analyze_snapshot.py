import json
import os
from collections import Counter
from datetime import datetime, timezone
from statistics import median

PATH = "data/samples/vehicles.json"

with open(PATH) as f:
    vehicles = json.load(f)["data"]

# Processing time ≈ when the file was written by fetch_vehicles.py
fetched_at = datetime.fromtimestamp(os.path.getmtime(PATH), tz=timezone.utc)
print(f"Fetched at (UTC): {fetched_at:%Y-%m-%d %H:%M:%S}")
print(f"Vehicles: {len(vehicles)}\n")

def rel_id(v, name):
    """Safely get a relationship ID (route/stop/trip); None if missing."""
    data = v.get("relationships", {}).get(name, {}).get("data")
    return data["id"] if data else None

# 1. Revenue vs non-revenue
print("revenue:", dict(Counter(v["attributes"]["revenue"] for v in vehicles)))

# 2. Status values
print("current_status:", dict(Counter(v["attributes"]["current_status"] for v in vehicles)))

# 3. Null counts per attribute
null_counts = Counter(
    k for v in vehicles for k, val in v["attributes"].items() if val is None
)
print("null counts:", dict(null_counts))

# 4. Missing relationships
for name in ["route", "trip", "stop"]:
    missing = sum(1 for v in vehicles if rel_id(v, name) is None)
    print(f"vehicles with no {name}: {missing}")

# 5. Staleness = processing time - event time
lags = []
for v in vehicles:
    event_time = datetime.fromisoformat(v["attributes"]["updated_at"])  # keeps -05:00
    lags.append((fetched_at - event_time).total_seconds())

print(f"\nlag seconds -> min {min(lags):.0f}, median {median(lags):.0f}, max {max(lags):.0f}")
print("vehicles stale > 2 min:", sum(1 for lag in lags if lag > 120))
print("vehicles stale > 10 min:", sum(1 for lag in lags if lag > 600))

# 6. Busiest routes right now
routes = Counter(rel_id(v, "route") for v in vehicles)
print("\ntop 10 routes by active buses:", routes.most_common(10))