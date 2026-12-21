import os
import sys
import requests
from dotenv import load_dotenv

load_dotenv()  # reads .env into environment variables

def check(name, ok, detail=""):
    print(f"{'✅' if ok else '❌'} {name} {detail}")
    return ok

results = []

mbta_key = os.getenv("MBTA_API_KEY")
census_key = os.getenv("CENSUS_API_KEY")
results.append(check("MBTA_API_KEY loaded", bool(mbta_key)))
results.append(check("CENSUS_API_KEY loaded", bool(census_key)))

# MBTA: list bus routes (type 3), key sent in a header, not the URL
r = requests.get(
    "https://api-v3.mbta.com/routes",
    params={"filter[type]": 3},
    headers={"x-api-key": mbta_key},
    timeout=10,
)
n = len(r.json().get("data", [])) if r.ok else 0
results.append(check("MBTA API", r.ok, f"(HTTP {r.status_code}, {n} bus routes)"))

# Census: name of Massachusetts (state FIPS 25) from ACS 5-year
r = requests.get(
    "https://api.census.gov/data/2023/acs/acs5",
    params={"get": "NAME", "for": "state:25", "key": census_key},
    timeout=10,
)
ok = r.ok and r.headers.get("content-type", "").startswith("application/json")
results.append(check("Census API", ok, f"(HTTP {r.status_code})"))

sys.exit(0 if all(results) else 1)