import csv
import json
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

GTFS = Path("data/gtfs")
STREAM = "data/samples/vehicles_stream.jsonl"
BOSTON = ZoneInfo("America/New_York")
GRACE = timedelta(minutes=10)


def read(name):
    with (GTFS / name).open(encoding="utf-8") as f:
        return list(csv.DictReader(f))


def active_services(d, calendar, calendar_dates):
    """service_ids running on date d: weekly pattern plus date exceptions."""
    ymd = d.strftime("%Y%m%d")
    weekday = d.strftime("%A").lower()  # "monday", matching calendar.txt columns
    active = {
        c["service_id"]
        for c in calendar
        if c["start_date"] <= ymd <= c["end_date"] and c[weekday] == "1"
    }
    for cd in calendar_dates:
        if cd["date"] == ymd:
            if cd["exception_type"] == "1":
                active.add(cd["service_id"])
            elif cd["exception_type"] == "2":
                active.discard(cd["service_id"])
    return active


def gtfs_time(service_date, hhmmss):
    """Convert a GTFS time (can exceed 24:00:00) to a Boston datetime."""
    h, m, s = map(int, hhmmss.split(":"))
    midnight = datetime(service_date.year, service_date.month, service_date.day, tzinfo=BOSTON)
    return midnight + timedelta(hours=h, minutes=m, seconds=s)


# 1. Capture time and the set of trips seen live
with open(STREAM) as f:
    events = [json.loads(line) for line in f]
capture = datetime.fromisoformat(events[0]["received_at"]).astimezone(BOSTON)
print(f"Stream captured at {capture:%Y-%m-%d %H:%M:%S %Z}")

live_trips = set()
for e in events:
    if e["event"] == "reset":
        records = e["data"]
    elif e["event"] in ("add", "update"):
        records = [e["data"]]
    else:
        continue
    for v in records:
        trip_id = (v["relationships"]["trip"]["data"] or {}).get("id")
        if trip_id:
            live_trips.add(trip_id)

# 2. Load schedule tables (small ones fully into memory)
calendar = read("calendar.txt")
calendar_dates = read("calendar_dates.txt")
trips = read("trips.txt")
bus_routes = {
    r["route_id"]
    for r in read("routes.txt")
    if r["route_type"] == "3" and not r["route_id"].startswith("Shuttle-")
}

# 3. Candidate trips from yesterday's and today's service days
today = capture.date()
candidates = {}  # (trip_id, service_date) -> route_id
for service_date in (today - timedelta(days=1), today):
    services = active_services(service_date, calendar, calendar_dates)
    print(f"{service_date} ({service_date:%A}): {len(services)} active service_ids")
    for t in trips:
        if t["route_id"] in bus_routes and t["service_id"] in services:
            candidates[(t["trip_id"], service_date)] = t["route_id"]

# 4. First and last scheduled time per candidate trip (one pass over stop_times)
candidate_ids = {trip_id for trip_id, _ in candidates}
first, last = {}, {}
with (GTFS / "stop_times.txt").open(encoding="utf-8") as f:
    for row in csv.DictReader(f):
        tid = row["trip_id"]
        if tid not in candidate_ids:
            continue
        seq = int(row["stop_sequence"])
        if tid not in first or seq < first[tid][0]:
            first[tid] = (seq, row["departure_time"])
        if tid not in last or seq > last[tid][0]:
            last[tid] = (seq, row["arrival_time"])

# 5. Today's totals, including after-midnight trips
todays = [tid for (tid, d) in candidates if d == today and tid in first]
after_midnight = sum(1 for tid in todays if int(first[tid][1].split(":")[0]) >= 24)
print(f"\nRegular bus trips scheduled for {today}: {len(todays):,}")
print(f"  starting at or after midnight (GTFS hour >= 24): {after_midnight}")

# 6. Trips that should be running at capture time
in_progress = []
for (tid, d), route in candidates.items():
    if tid not in first:
        continue
    start = gtfs_time(d, first[tid][1])
    end = gtfs_time(d, last[tid][1])
    if start <= capture - GRACE and end >= capture:
        in_progress.append((tid, route, start))

missing = [x for x in in_progress if x[0] not in live_trips]
print(f"\nShould be running at capture (started {GRACE} or more earlier, not yet finished): {len(in_progress)}")
print(f"  seen in live feed: {len(in_progress) - len(missing)}")
print(f"  NOT seen (rough ghost candidates): {len(missing)} ({len(missing) / len(in_progress):.1%})")
print("Routes with most unseen trips:", Counter(r for _, r, _ in missing).most_common(5))
for tid, route, start in sorted(missing, key=lambda x: x[2])[:5]:
    print(f"  route {route:>5}  trip {tid}  scheduled start {start:%H:%M}")