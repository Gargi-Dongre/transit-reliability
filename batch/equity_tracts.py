"""Stops -> census tracts -> ACS median household income, written to Iceberg."""
import os

import boto3
import duckdb
import geopandas as gpd
import pandas as pd
import pyarrow as pa
import requests
from dotenv import load_dotenv
from pyiceberg.catalog import load_catalog

load_dotenv()

REGION = os.environ.get("AWS_REGION", "us-east-2")
DATABASE = os.environ["GLUE_DATABASE"]
CENSUS_KEY = os.environ["CENSUS_API_KEY"]
ACS_YEAR = 2023                      # ACS 5-year 2019-2023, 2020-vintage tracts
STATE_FIPS = "25"                    # Massachusetts
TIGER_URL = (f"https://www2.census.gov/geo/tiger/TIGER{ACS_YEAR}/TRACT/"
             f"tl_{ACS_YEAR}_{STATE_FIPS}_tract.zip")
GTFS = "data/gtfs"


def acs_income():
    r = requests.get(
        f"https://api.census.gov/data/{ACS_YEAR}/acs/acs5",
        params={"get": "NAME,B19013_001E,B19013_001M", "for": "tract:*",
                "in": [f"state:{STATE_FIPS}", "county:*"], "key": CENSUS_KEY},
        timeout=60,
    )
    r.raise_for_status()
    header, *rows = r.json()
    df = pd.DataFrame(rows, columns=header)
    df["geoid"] = df["state"] + df["county"] + df["tract"]
    df["median_household_income"] = pd.to_numeric(df["B19013_001E"], errors="coerce")
    df["income_moe"] = pd.to_numeric(df["B19013_001M"], errors="coerce")
    # Census uses large negative sentinels (e.g. -666666666) for "not available"
    df.loc[df["median_household_income"] < 0, "median_household_income"] = None
    df.loc[df["income_moe"] < 0, "income_moe"] = None
    return df.rename(columns={"NAME": "tract_name"})[
        ["geoid", "tract_name", "median_household_income", "income_moe"]]


def bus_route_stops():
    def csv(name):
        return (f"read_csv('{GTFS}/{name}.txt', all_varchar = true, header = true, "
                f"delim = ',', quote = '\"', escape = '\"')")

    return duckdb.sql(f"""
        select distinct t.route_id, s.stop_id, s.stop_name,
               cast(s.stop_lat as double) as stop_lat,
               cast(s.stop_lon as double) as stop_lon
        from {csv('stop_times')} st
        join {csv('trips')} t on t.trip_id = st.trip_id
        join {csv('routes')} r on r.route_id = t.route_id
        join {csv('stops')} s on s.stop_id = st.stop_id
        where r.route_type = '3' and r.route_id not like 'Shuttle-%'
    """).df()


def stop_tracts(route_stops, income):
    stops = route_stops.drop_duplicates("stop_id")[["stop_id", "stop_name", "stop_lat", "stop_lon"]]
    pts = gpd.GeoDataFrame(stops, crs="EPSG:4326",
                           geometry=gpd.points_from_xy(stops.stop_lon, stops.stop_lat))
    tracts = gpd.read_file(TIGER_URL)[["GEOID", "geometry"]].to_crs("EPSG:4326")
    joined = gpd.sjoin(pts, tracts, how="left", predicate="within")
    out = (pd.DataFrame(joined.drop(columns=["geometry", "index_right"]))
           .rename(columns={"GEOID": "geoid"})
           .merge(income, on="geoid", how="left"))
    out["acs_year"] = ACS_YEAR
    return out


def route_income(route_stops, st):
    m = route_stops[["route_id", "stop_id"]].merge(
        st[["stop_id", "geoid", "median_household_income"]], on="stop_id", how="left")
    g = m.groupby("route_id").agg(
        stops=("stop_id", "nunique"),
        tracts_served=("geoid", "nunique"),
        stops_with_income=("median_household_income", "count"),
        route_median_income=("median_household_income", "median"),
        route_mean_income=("median_household_income", "mean"),
        min_tract_income=("median_household_income", "min"),
        max_tract_income=("median_household_income", "max"),
    ).reset_index()
    g["acs_year"] = ACS_YEAR
    return g


def write_iceberg(df, name):
    creds = boto3.Session().get_credentials().get_frozen_credentials()
    catalog = load_catalog("glue", **{
        "type": "glue", "glue.region": REGION, "s3.region": REGION,
        "s3.access-key-id": creds.access_key, "s3.secret-access-key": creds.secret_key,
    })
    arrow = pa.Table.from_pandas(df, preserve_index=False)
    tbl = catalog.create_table_if_not_exists(f"{DATABASE}.{name}", schema=arrow.schema)
    tbl.overwrite(arrow)
    print(f"{name}: {len(df):,} rows")


def main():
    income = acs_income()
    print(f"ACS tracts: {len(income):,} ({income['median_household_income'].notna().sum():,} with income)")
    route_stops = bus_route_stops()
    print(f"Bus route-stop pairs: {len(route_stops):,}, distinct stops: {route_stops['stop_id'].nunique():,}")
    st = stop_tracts(route_stops, income)
    print(f"Stops matched to a tract: {st['geoid'].notna().mean():.1%}, "
          f"with income: {st['median_household_income'].notna().mean():.1%}")
    write_iceberg(st, "equity_stop_tracts")
    write_iceberg(route_income(route_stops, st), "equity_route_income")


if __name__ == "__main__":
    main()