import json
import os
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv()

BASE_URL = "https://api-v3.mbta.com"
HEADERS = {"x-api-key": os.getenv("MBTA_API_KEY")}

# All vehicles on bus routes (route_type 3 = bus in GTFS)
response = requests.get(
    f"{BASE_URL}/vehicles",
    params={"filter[route_type]": 3},
    headers=HEADERS,
    timeout=10,
)
response.raise_for_status()  # turns HTTP errors into Python exceptions
payload = response.json()

# Save the raw response so we can study it without re-calling the API
out_dir = Path("data/samples")
out_dir.mkdir(parents=True, exist_ok=True)
(out_dir / "vehicles.json").write_text(json.dumps(payload, indent=2))

vehicles = payload["data"]
print(f"Buses reporting right now: {len(vehicles)}")
print(f"Top-level keys in response: {list(payload.keys())}")
print("\nFirst vehicle (full record):")
print(json.dumps(vehicles[0], indent=2))

print(
    "\nRate limit:",
    response.headers.get("x-ratelimit-remaining"),
    "requests remaining of",
    response.headers.get("x-ratelimit-limit"),
)