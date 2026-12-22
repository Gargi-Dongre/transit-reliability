import csv
import json
import zipfile
from pathlib import Path

import requests

GTFS_URL = "https://cdn.mbta.com/MBTA_GTFS.zip"
GTFS_DIR = Path("data/gtfs")
ZIP_PATH = GTFS_DIR / "MBTA_GTFS.zip"

GTFS_DIR.mkdir(parents=True, exist_ok=True)

# 1. Download the zip in chunks
print(f"Downloading {GTFS_URL} ...")
with requests.get(GTFS_URL, stream=True, timeout=(10, 120)) as r:
    r.raise_for_status()
    with ZIP_PATH.open("wb") as f:
        for chunk in r.iter_content(chunk_size=1024 * 1024):
            f.write(chunk)
print(f"Saved {ZIP_PATH} ({ZIP_PATH.stat().st_size / 1e6:.1f} MB)")

# 2. Extract all files
with zipfile.ZipFile(ZIP_PATH) as z:
    z.extractall(GTFS_DIR)

# 3. Inventory: row count per file
print("\nFiles in the feed (rows, excluding header):")
for path in sorted(GTFS_DIR.glob("*.txt")):
    with path.open(encoding="utf-8") as f:
        rows = sum(1 for _ in f) - 1
    print(f"  {path.name:<30} {rows:>12,}")

# 4. Feed version and validity window
with (GTFS_DIR / "feed_info.txt").open(encoding="utf-8") as f:
    info = next(csv.DictReader(f))
print(f"\nFeed version: {info.get('feed_version')}")
print(f"Valid from {info.get('feed_start_date')} to {info.get('feed_end_date')}")

# 5. Bus routes, and whether the shuttle route is in the schedule
with (GTFS_DIR / "routes.txt").open(encoding="utf-8") as f:
    routes = list(csv.DictReader(f))
all_route_ids = {r["route_id"] for r in routes}
bus_routes = {r["route_id"] for r in routes if r["route_type"] == "3"}
print(f"\nBus routes in GTFS: {len(bus_routes)}")
print("Shuttle-Generic-Blue in routes.txt:", "Shuttle-Generic-Blue" in all_route_ids)

# 6. Join key coverage: do live trip_ids exist in trips.txt?
with (GTFS_DIR / "trips.txt").open(encoding="utf-8") as f:
    gtfs_trips = {row["trip_id"] for row in csv.DictReader(f)}

live_trips = {}
with open("data/samples/vehicles_stream.jsonl") as f:
    for line in f:
        e = json.loads(line)
        if e["event"] in ("add", "update"):
            rel = e["data"]["relationships"]
            trip_id = (rel["trip"]["data"] or {}).get("id")
            route_id = (rel["route"]["data"] or {}).get("id")
            if trip_id:
                live_trips[trip_id] = route_id

regular = {t for t, r in live_trips.items() if not (r or "").startswith("Shuttle-")}
shuttle = set(live_trips) - regular
matched = regular & gtfs_trips

print(f"\nLive regular-bus trips: {len(regular)}")
print(f"  found in GTFS trips.txt: {len(matched)} ({len(matched) / len(regular):.1%})")
print(f"Live shuttle trips: {len(shuttle)}")
print(f"  found in GTFS trips.txt: {len(shuttle & gtfs_trips)}")

unmatched = sorted(regular - gtfs_trips)[:5]
if unmatched:
    print("Examples of unmatched regular trips:", unmatched)