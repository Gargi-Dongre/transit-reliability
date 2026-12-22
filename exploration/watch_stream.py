import json
import os
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv()

URL = "https://api-v3.mbta.com/vehicles"
PARAMS = {"filter[route_type]": 3}
HEADERS = {
    "x-api-key": os.getenv("MBTA_API_KEY"),
    "Accept": "text/event-stream",  # asks the API for streaming mode
}
RUN_SECONDS = 60

out_path = Path("data/samples/vehicles_stream.jsonl")
out_path.parent.mkdir(parents=True, exist_ok=True)

counts = Counter()
examples = {}
event_type = None
start = time.time()

with requests.get(
    URL, params=PARAMS, headers=HEADERS, stream=True, timeout=(10, 60)
) as response, out_path.open("w") as out:
    response.raise_for_status()

    for line in response.iter_lines(decode_unicode=True):
        if time.time() - start > RUN_SECONDS:
            break

        if not line:
            continue  # blank line = end of one event

        if line.startswith(":"):
            counts["keep-alive"] += 1  # SSE comment line, used as a heartbeat
            continue

        field, _, value = line.partition(":")
        value = value.lstrip()

        if field == "event":
            event_type = value
        elif field == "data":
            data = json.loads(value)
            counts[event_type] += 1
            examples.setdefault(event_type, data)
            record = {
                "event": event_type,
                "received_at": datetime.now(timezone.utc).isoformat(),
                "data": data,
            }
            out.write(json.dumps(record) + "\n")

print(f"Ran for {RUN_SECONDS}s. Events by type: {dict(counts)}")

if "reset" in examples:
    print(f"\n'reset' carried {len(examples['reset'])} vehicles (the full current state)")

for et in ["add", "update", "remove"]:
    if et in examples:
        print(f"\nExample '{et}' event:")
        print(json.dumps(examples[et], indent=2))

print(f"\nSaved raw events to {out_path}")