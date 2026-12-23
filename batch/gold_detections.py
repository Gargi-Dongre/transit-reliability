import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.insert(0, "streaming")
from spark_session import get_spark, table  # noqa: E402

TZ = "America/New_York"
GRACE = "INTERVAL 10 MINUTES"        # ghost grace period (D6)
BUNCHING_RATIO = 0.25                # actual < 25% of scheduled headway
MIN_SCHED_HEADWAY_S = 300            # ignore scheduled headways under 5 min
MAX_MATCH_S = 3 * 3600               # observed vs scheduled arrival must be within 3h
COVERAGE_MIN_EVENTS = 50             # events per minute to count as "collecting"
COVERAGE_MAX_GAP_MIN = 2             # gap that splits collection windows
CANCELLED = ["CANCELLED", "CANCELED"]


def secs(col):
    return F.unix_timestamp(col)


def gtfs_ts(date_col, time_col):
    """GTFS HH:MM:SS (hours can exceed 24) on a service date -> UTC timestamp."""
    p = F.split(time_col, ":")
    s = p[0].cast("int") * 3600 + p[1].cast("int") * 60 + p[2].cast("int")
    local = date_col.cast("timestamp") + F.make_dt_interval(F.lit(0), F.lit(0), F.lit(0), s)
    return F.to_utc_timestamp(local, TZ)


def service_dates(spark, vehicles):
    b = vehicles.select(
        F.to_date(F.from_utc_timestamp(F.min("event_time"), TZ)).alias("lo"),
        F.to_date(F.from_utc_timestamp(F.max("event_time"), TZ)).alias("hi"),
    ).first()
    return spark.range(1).select(
        F.explode(F.sequence(F.date_sub(F.lit(b.lo), 1), F.lit(b.hi))).alias("service_date")
    )


def active_services(spark, dates):
    cal = spark.table(table("gtfs_calendar"))
    cal_dates = spark.table(table("gtfs_calendar_dates"))
    days = ["sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"]
    runs = F.coalesce(*[F.when(F.dayofweek("service_date") == i + 1, F.col(d))
                        for i, d in enumerate(days)])
    ymd = F.date_format("service_date", "yyyyMMdd")
    weekly = (dates.crossJoin(cal)
              .where((F.col("start_date") <= ymd) & (ymd <= F.col("end_date")) & (runs == "1"))
              .select("service_date", "service_id"))
    exc = cal_dates.withColumn("service_date", F.to_date("date", "yyyyMMdd"))
    added = (exc.where(F.col("exception_type") == "1")
             .join(dates, "service_date").select("service_date", "service_id"))
    removed = exc.where(F.col("exception_type") == "2").select("service_date", "service_id")
    return (weekly.unionByName(added).distinct()
            .join(removed, ["service_date", "service_id"], "left_anti"))


def scheduled_stops(spark, dates):
    routes = (spark.table(table("gtfs_routes"))
              .where((F.col("route_type") == "3") & ~F.col("route_id").startswith("Shuttle-"))
              .select("route_id"))
    trips = (spark.table(table("gtfs_trips")).join(routes, "route_id")
             .select("trip_id", "route_id", "service_id",
                     F.col("direction_id").cast("int").alias("direction_id")))
    instances = trips.join(active_services(spark, dates), "service_id")
    st = spark.table(table("gtfs_stop_times")).select(
        "trip_id", F.col("stop_sequence").cast("int").alias("stop_sequence"), "stop_id",
        F.coalesce("arrival_time", "departure_time").alias("arr"),
        F.coalesce("departure_time", "arrival_time").alias("dep"), "feed_version",
    )
    return (instances.join(st, "trip_id")
            .withColumn("scheduled_arrival", gtfs_ts(F.col("service_date"), F.col("arr")))
            .withColumn("scheduled_departure", gtfs_ts(F.col("service_date"), F.col("dep")))
            .drop("arr", "dep", "service_id"))


def build_arrivals(vehicles, sched):
    obs = (vehicles
           .where((F.col("current_status") == "STOPPED_AT") & ~F.col("is_shuttle")
                  & F.col("trip_id").isNotNull() & F.col("current_stop_sequence").isNotNull())
           .withColumn("obs_day", F.to_date(F.from_utc_timestamp(
               F.col("event_time") - F.expr("INTERVAL 4 HOURS"), TZ)))
           .groupBy("trip_id", F.col("current_stop_sequence").alias("stop_sequence"),
                    "vehicle_id", "obs_day")
           .agg(F.min("event_time").alias("arrival_time")))
    diff = F.abs(secs("arrival_time") - secs("scheduled_arrival"))
    joined = obs.join(sched, ["trip_id", "stop_sequence"]).where(diff <= MAX_MATCH_S)
    w = Window.partitionBy("trip_id", "stop_sequence", "vehicle_id", "obs_day").orderBy(diff)
    return (joined.withColumn("rn", F.row_number().over(w)).where("rn = 1")
            .select("service_date", "trip_id", "route_id", "direction_id", "stop_id",
                    "stop_sequence", "vehicle_id", "arrival_time", "scheduled_arrival",
                    (secs("arrival_time") - secs("scheduled_arrival")).alias("delay_seconds"),
                    "feed_version"))


def build_bunching(arrivals):
    w = Window.partitionBy("service_date", "route_id", "direction_id", "stop_id").orderBy("arrival_time")
    a = (arrivals
         .withColumn("prev_trip_id", F.lag("trip_id").over(w))
         .withColumn("prev_arrival", F.lag("arrival_time").over(w))
         .withColumn("prev_scheduled", F.lag("scheduled_arrival").over(w))
         .where(F.col("prev_trip_id").isNotNull() & (F.col("prev_trip_id") != F.col("trip_id")))
         .withColumn("actual_headway_s", secs("arrival_time") - secs("prev_arrival"))
         .withColumn("scheduled_headway_s",
                     F.abs(secs("scheduled_arrival") - secs("prev_scheduled"))))
    return a.withColumn(
        "is_bunched",
        (F.col("scheduled_headway_s") >= MIN_SCHED_HEADWAY_S)
        & (F.col("actual_headway_s") < BUNCHING_RATIO * F.col("scheduled_headway_s")),
    ).select("service_date", "route_id", "direction_id", "stop_id", "trip_id", "prev_trip_id",
             "arrival_time", "prev_arrival", "actual_headway_s", "scheduled_headway_s",
             "is_bunched")


def build_coverage(vehicles):
    per_min = (vehicles.groupBy(F.date_trunc("minute", "received_at").alias("minute")).count()
               .where(F.col("count") >= COVERAGE_MIN_EVENTS))
    w = Window.orderBy("minute")
    isl = (per_min
           .withColumn("gap_min", (secs("minute") - secs(F.lag("minute").over(w))) / 60)
           .withColumn("new", F.when(F.col("gap_min").isNull()
                                     | (F.col("gap_min") > COVERAGE_MAX_GAP_MIN), 1).otherwise(0))
           .withColumn("island", F.sum("new").over(w.rowsBetween(Window.unboundedPreceding, 0))))
    return isl.groupBy("island").agg(
        F.min("minute").alias("window_start"),
        (F.max("minute") + F.expr("INTERVAL 1 MINUTE")).alias("window_end"),
        F.count("*").alias("minutes"),
    )


def build_trip_status(sched, vehicles, predictions, coverage):
    keys = ["trip_id", "service_date"]
    trips = sched.groupBy("trip_id", "service_date", "route_id", "direction_id", "feed_version").agg(
        F.min("scheduled_departure").alias("scheduled_start"),
        F.max("scheduled_arrival").alias("scheduled_end"))

    seen = (vehicles.where(F.col("trip_id").isNotNull())
            .select("trip_id", F.date_trunc("hour", "event_time").alias("h")).distinct())
    observed = (trips.join(seen, "trip_id")
                .where((F.col("h") >= F.date_trunc("hour", "scheduled_start") - F.expr("INTERVAL 1 HOUR"))
                       & (F.col("h") <= F.col("scheduled_end") + F.expr("INTERVAL 3 HOURS")))
                .select(*keys).distinct().withColumn("observed", F.lit(True)))

    canc = (predictions.where(F.col("schedule_relationship").isin(CANCELLED))
            .select("trip_id", F.date_trunc("hour", "received_at").alias("h")).distinct())
    cancelled = (trips.join(canc, "trip_id")
                 .where((F.col("h") >= F.col("scheduled_start") - F.expr("INTERVAL 6 HOURS"))
                        & (F.col("h") <= F.col("scheduled_end")))
                 .select(*keys).distinct().withColumn("announced", F.lit(True)))

    evaluable = (trips.crossJoin(F.broadcast(coverage))
                 .where((F.col("scheduled_start") >= F.col("window_start"))
                        & (F.col("scheduled_end") + F.expr(GRACE) <= F.col("window_end")))
                 .select(*keys).distinct().withColumn("evaluable", F.lit(True)))

    return (trips.join(observed, keys, "left").join(cancelled, keys, "left")
            .join(evaluable, keys, "left")
            .withColumn("status",
                        F.when(F.col("evaluable").isNull(), "not_evaluated")
                        .when(F.col("observed"), "observed")
                        .when(F.col("announced"), "announced_cancellation")
                        .otherwise("silent_ghost"))
            .select("service_date", "trip_id", "route_id", "direction_id",
                    "scheduled_start", "scheduled_end", "status", "feed_version"))


def write(df, name, partition=True):
    w = df.writeTo(table(name)).using("iceberg").tableProperty("format-version", "2")
    if partition:
        w = w.partitionedBy(F.col("service_date"))
    w.createOrReplace()
    print(f"{name}: {spark_ref.table(table(name)).count():,} rows")


def main():
    global spark_ref
    spark = spark_ref = get_spark("gold_detections")
    vehicles = spark.table(table("silver_vehicle_positions")).select(
        "vehicle_id", "trip_id", "current_status", "current_stop_sequence",
        "event_time", "received_at", "is_shuttle")
    predictions = spark.table(table("silver_predictions")).select(
        "trip_id", "schedule_relationship", "received_at")

    dates = service_dates(spark, vehicles)
    sched = scheduled_stops(spark, dates).cache()

    arrivals = build_arrivals(vehicles, sched)
    write(arrivals, "gold_arrivals")
    arrivals = spark.table(table("gold_arrivals"))
    write(build_bunching(arrivals), "gold_bunching")

    coverage = build_coverage(vehicles)
    write(coverage, "gold_collection_windows", partition=False)
    coverage = spark.table(table("gold_collection_windows"))
    write(build_trip_status(sched, vehicles, predictions, coverage), "gold_trip_status")
    spark.stop()


if __name__ == "__main__":
    main()