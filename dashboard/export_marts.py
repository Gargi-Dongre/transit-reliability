"""Export mart tables from Iceberg to small Parquet files for the dashboard."""
import os
from pathlib import Path

import boto3
from dotenv import load_dotenv
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import In

load_dotenv()
REGION = os.environ.get("AWS_REGION", "us-east-2")
DATABASE = os.environ["GLUE_DATABASE"]
OUT = Path("dashboard/data")
TABLES = [
    "mart_daily_route_reliability", "mart_worst_routes", "mart_ghost_rate_by_hour",
    "mart_bunching_hotspots", "mart_route_equity", "mart_equity_by_quartile",
    "gold_collection_windows", "equity_stop_tracts",
]


def main():
    creds = boto3.Session().get_credentials().get_frozen_credentials()
    catalog = load_catalog("glue", **{
        "type": "glue", "glue.region": REGION, "s3.region": REGION,
        "s3.access-key-id": creds.access_key, "s3.secret-access-key": creds.secret_key,
    })
    OUT.mkdir(parents=True, exist_ok=True)
    for name in TABLES:
        df = catalog.load_table(f"{DATABASE}.{name}").scan().to_pandas()
        df.to_parquet(OUT / f"{name}.parquet", index=False)
        print(f"{name}: {len(df):,} rows")
    ghosts = catalog.load_table(f"{DATABASE}.gold_trip_status").scan(
        row_filter=In("status", ["silent_ghost", "announced_cancellation"])).to_pandas()
    ghosts.to_parquet(OUT / "ghost_trips.parquet", index=False)
    print(f"ghost_trips: {len(ghosts):,} rows")


if __name__ == "__main__":
    main()