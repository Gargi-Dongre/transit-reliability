from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

DATA = Path(__file__).parent / "data"
TZ = "America/New_York"

st.set_page_config(page_title="Boston Bus Reliability & Ghost Buses", page_icon="🚌", layout="wide")


@st.cache_data
def load(name):
    return pd.read_parquet(DATA / f"{name}.parquet")


daily = load("mart_daily_route_reliability")
worst = load("mart_worst_routes")
by_hour = load("mart_ghost_rate_by_hour")
hotspots = load("mart_bunching_hotspots")
route_eq = load("mart_route_equity")
quart = load("mart_equity_by_quartile")
windows = load("gold_collection_windows")
ghosts = load("ghost_trips")

names = (pd.concat([daily[["route_id", "route_short_name"]], worst[["route_id", "route_short_name"]]])
         .drop_duplicates("route_id").set_index("route_id")["route_short_name"])


def route_label(route_ids):
    return route_ids.map(names).fillna(route_ids)


# ---------- Header ----------
st.title("🚌 Boston Bus Reliability & Ghost Bus Detector")
w_start = pd.to_datetime(windows["window_start"], utc=True).dt.tz_convert(TZ)
w_end = pd.to_datetime(windows["window_end"], utc=True).dt.tz_convert(TZ)
st.caption(
    f"Live MBTA bus data streamed through Redpanda → Spark Structured Streaming → Apache Iceberg on S3 → dbt. "
    f"{int(windows['minutes'].sum() / 60)} hours of collection between "
    f"{w_start.min():%b %d %H:%M} and {w_end.max():%b %d %H:%M} (Boston time)."
)

arr = daily.dropna(subset=["arrivals"])
on_time = (arr["arrivals"] * arr["on_time_rate"]).sum() / arr["arrivals"].sum()
bun = daily.dropna(subset=["headway_pairs"])
bunching = bun["bunched_pairs"].sum() / bun["headway_pairs"].sum()
evaluated = int(by_hour["evaluated_trips"].sum())
silent = int(by_hour["silent_ghosts"].sum())
announced = int(by_hour["announced_cancellations"].sum())

c1, c2, c3, c4 = st.columns(4)
c1.metric("Stop arrivals observed", f"{int(arr['arrivals'].sum()):,}")
c2.metric("On time (−1 to +6 min)", f"{on_time:.1%}")
c3.metric("Bunched arrivals", f"{bunching:.1%}")
c4.metric("Silent ghost trips", f"{silent:,}", f"{silent / evaluated:.2%} of {evaluated:,} evaluated", delta_color="off")

tab1, tab2, tab3, tab4, tab5 = st.tabs(
    ["Route reliability", "Ghost trips", "Bunching hotspots", "Equity", "Method & limits"])

# ---------- Route reliability ----------
with tab1:
    w = worst.copy()
    w["route"] = route_label(w["route_id"])
    st.subheader("Least on-time routes")
    top = w.nsmallest(15, "on_time_rate")
    st.altair_chart(
        alt.Chart(top).mark_bar().encode(
            x=alt.X("on_time_rate:Q", title="On-time rate", axis=alt.Axis(format="%")),
            y=alt.Y("route:N", sort="x", title="Route"),
            tooltip=["route", "route_long_name",
                     alt.Tooltip("on_time_rate:Q", format=".1%"),
                     alt.Tooltip("median_delay_s:Q", title="median delay (s)"), "arrivals"],
        ), use_container_width=True)
    st.subheader("All routes (≥ 500 observed arrivals)")
    st.dataframe(
        w[["route", "route_long_name", "arrivals", "on_time_rate", "median_delay_s",
           "bunching_rate", "evaluated_trips", "silent_ghosts", "ghost_rate"]]
        .sort_values("on_time_rate"),
        hide_index=True, use_container_width=True,
        column_config={
            "on_time_rate": st.column_config.NumberColumn("on time", format="percent"),
            "bunching_rate": st.column_config.NumberColumn("bunching", format="percent"),
            "ghost_rate": st.column_config.NumberColumn("ghost rate", format="percent"),
        })

# ---------- Ghost trips ----------
with tab2:
    st.subheader("Silent ghost rate by scheduled start hour")
    st.altair_chart(
        alt.Chart(by_hour).mark_bar().encode(
            x=alt.X("start_hour_local:O", title="Scheduled start hour (Boston)"),
            y=alt.Y("ghost_rate:Q", title="Silent ghost rate", axis=alt.Axis(format="%")),
            tooltip=["start_hour_local", "evaluated_trips", "silent_ghosts",
                     "announced_cancellations", alt.Tooltip("ghost_rate:Q", format=".2%")],
        ), use_container_width=True)
    st.subheader("Detected ghost trips")
    g = ghosts.copy()
    g["route"] = route_label(g["route_id"])
    g["scheduled_start"] = pd.to_datetime(g["scheduled_start"], utc=True).dt.tz_convert(TZ)
    st.dataframe(
        g.sort_values("scheduled_start", ascending=False)[
            ["service_date", "route", "trip_id", "direction_id", "scheduled_start", "status"]],
        hide_index=True, use_container_width=True)
    st.caption("Silent ghost: scheduled, never seen in the live feed during its window + 10 min, "
               "and not announced as cancelled. A bus with a failed tracker looks identical.")

# ---------- Bunching hotspots ----------
with tab3:
    st.subheader("Where buses bunch")
    min_pairs = st.slider("Minimum consecutive-arrival pairs at a stop", 20, 200, 40, step=10)
    h = hotspots[hotspots["headway_pairs"] >= min_pairs].dropna(subset=["stop_lat", "stop_lon"]).copy()
    h["route"] = route_label(h["route_id"])
    h["size"] = 40 + 400 * h["bunching_rate"]
    h["color"] = h["bunching_rate"].apply(
        lambda r: [220, int(200 * (1 - min(r * 3, 1))), 40, 180])
    st.map(h, latitude="stop_lat", longitude="stop_lon", size="size", color="color")
    st.dataframe(
        h.nlargest(25, "bunching_rate")[["route", "direction_id", "stop_name", "headway_pairs",
                                         "bunched_pairs", "bunching_rate"]],
        hide_index=True, use_container_width=True,
        column_config={"bunching_rate": st.column_config.NumberColumn("bunching", format="percent")})

# ---------- Equity ----------
with tab4:
    st.subheader("Reliability by route income quartile")
    q = quart.sort_values("income_quartile").copy()
    q["quartile"] = q["income_quartile"].map(
        {1: "Q1 (lowest income)", 2: "Q2", 3: "Q3", 4: "Q4 (highest income)"})
    long = q.melt(id_vars=["quartile"], value_vars=["on_time_rate", "bunching_rate"],
                  var_name="metric", value_name="rate")
    st.altair_chart(
        alt.Chart(long).mark_bar().encode(
            x=alt.X("quartile:N", title=None), y=alt.Y("rate:Q", axis=alt.Axis(format="%")),
            color="metric:N", xOffset="metric:N",
            tooltip=["quartile", "metric", alt.Tooltip("rate:Q", format=".1%")],
        ), use_container_width=True)
    st.subheader("Each route: income of the area it serves vs. on-time rate")
    r = route_eq.copy()
    r["route"] = route_label(r["route_id"])
    st.altair_chart(
        alt.Chart(r).mark_circle(opacity=0.7).encode(
            x=alt.X("route_median_income:Q", title="Median household income of tracts served ($)"),
            y=alt.Y("on_time_rate:Q", title="On-time rate", axis=alt.Axis(format="%")),
            size=alt.Size("arrivals:Q", legend=None),
            tooltip=["route", "route_long_name", alt.Tooltip("route_median_income:Q", format="$,.0f"),
                     alt.Tooltip("on_time_rate:Q", format=".1%"), "arrivals"],
        ), use_container_width=True)
    st.info(
        "Association, not causation. Lower-income areas include Boston's busiest, most frequent "
        "trunk routes, which bunch and run late more regardless of income. Tract income describes "
        "residents near stops, not riders. ACS 2019–2023 estimates have margins of error. "
        "Data covers a few days in a holiday week.")

# ---------- Method & limits ----------
with tab5:
    st.markdown("""
**Pipeline:** MBTA V3 streaming API (SSE) → Python producer → Redpanda (keyed by vehicle) →
Spark Structured Streaming → Iceberg bronze/silver on S3 (Glue catalog) → Spark gold detections →
dbt-athena marts → this dashboard (Parquet extracts, no live AWS queries).

**Definitions**
- *Arrival:* first `STOPPED_AT` report for a trip at a stop, matched to the GTFS schedule.
- *On time:* between 1 minute early and 6 minutes late.
- *Bunching:* consecutive arrivals of different trips at a stop less than 25% of the scheduled headway apart
  (scheduled headway ≥ 5 minutes).
- *Silent ghost:* scheduled trip never observed in its window + 10 min, not announced as cancelled, and
  only evaluated when the collector was running for the whole window.

**Limits:** short collection period; buses may skip `STOPPED_AT` reports at some stops;
tracker failures are indistinguishable from ghosts; shuttles are excluded.
""")
    st.dataframe(pd.DataFrame({"window_start (Boston)": w_start, "window_end (Boston)": w_end,
                               "minutes": windows["minutes"]}), hide_index=True)