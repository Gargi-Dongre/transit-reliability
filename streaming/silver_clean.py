from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from spark_session import table

BRONZE = table("bronze_events")
SILVER_VEHICLES = table("silver_vehicle_positions")
SILVER_PREDICTIONS = table("silver_predictions")
QUARANTINE = table("silver_quarantine")
WATERMARK = "2 minutes"          # decision D1
MAX_ROWS_PER_BATCH = "200000"
CHANGE_EVENTS = ["reset", "add", "update"]
VEHICLE_COLUMNS = [
    "vehicle_id", "label", "route_id", "trip_id", "stop_id", "direction_id",
    "current_status", "current_stop_sequence", "latitude", "longitude", "bearing",
    "occupancy_status", "revenue", "event_time", "received_at", "event_type",
    "is_shuttle", "payload_hash", "kafka_partition", "kafka_offset",
]

def _rel(name):
    return StructField(name, StructType([
        StructField("data", StructType([StructField("id", StringType())]))
    ]))


ENVELOPE = StructType([
    StructField("event", StringType()),
    StructField("received_at", StringType()),
    StructField("source", StringType()),
    StructField("data", StructType([
        StructField("id", StringType()),
        StructField("attributes", StructType([
            # vehicles
            StructField("bearing", IntegerType()),
            StructField("current_status", StringType()),
            StructField("current_stop_sequence", IntegerType()),
            StructField("direction_id", IntegerType()),
            StructField("label", StringType()),
            StructField("latitude", DoubleType()),
            StructField("longitude", DoubleType()),
            StructField("occupancy_status", StringType()),
            StructField("revenue", StringType()),
            StructField("updated_at", StringType()),
            # predictions
            StructField("arrival_time", StringType()),
            StructField("departure_time", StringType()),
            StructField("schedule_relationship", StringType()),
            StructField("status", StringType()),
            StructField("stop_sequence", IntegerType()),
        ])),
        StructField("relationships", StructType(
            [_rel("route"), _rel("stop"), _rel("trip"), _rel("vehicle")]
        )),
    ])),
])


def _create_tables(spark):
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SILVER_VEHICLES} (
            vehicle_id STRING, label STRING, route_id STRING, trip_id STRING, stop_id STRING,
            direction_id INT, current_status STRING, current_stop_sequence INT,
            latitude DOUBLE, longitude DOUBLE, bearing INT, occupancy_status STRING,
            revenue STRING, event_time TIMESTAMP, received_at TIMESTAMP, event_type STRING,
            is_shuttle BOOLEAN, payload_hash STRING, kafka_partition INT, kafka_offset BIGINT
        ) USING iceberg PARTITIONED BY (days(event_time))
        TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SILVER_PREDICTIONS} (
            prediction_id STRING, trip_id STRING, route_id STRING, stop_id STRING,
            vehicle_id STRING, direction_id INT, stop_sequence INT,
            arrival_time TIMESTAMP, departure_time TIMESTAMP,
            schedule_relationship STRING, status STRING, revenue STRING,
            received_at TIMESTAMP, event_type STRING, payload_hash STRING,
            kafka_partition INT, kafka_offset BIGINT
        ) USING iceberg PARTITIONED BY (days(received_at))
        TBLPROPERTIES ('format-version' = '2', 'write.parquet.compression-codec' = 'zstd')
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {QUARANTINE} (
            topic STRING, kafka_partition INT, kafka_offset BIGINT, value STRING,
            reason STRING, quarantined_at TIMESTAMP
        ) USING iceberg PARTITIONED BY (days(quarantined_at))
        TBLPROPERTIES ('format-version' = '2')
    """)


def _parsed(spark):
    bronze = (
        spark.readStream.format("iceberg")
        .option("streaming-max-rows-per-micro-batch", MAX_ROWS_PER_BATCH)
        .option("streaming-skip-overwrite-snapshots", "true")
        .option("streaming-skip-delete-snapshots", "true")
        .load(BRONZE)
    )
    env = bronze.withColumn("env", F.from_json("value", ENVELOPE))
    parsed = env.select(
        "topic", "kafka_partition", "kafka_offset", "value",
        F.col("env.event").alias("event_type"),
        F.to_timestamp("env.received_at").alias("received_at"),
        F.col("env.data").alias("d"),
        F.sha2(F.get_json_object("value", "$.data"), 256).alias("payload_hash"),
    )
    reason = (
        F.when(F.col("event_type").isNull(), "unparseable_envelope")
        .when(F.col("event_type") == "remove", F.lit(None))   # removes carry only an id
        .when(F.col("d.id").isNull(), "missing_id")
        .when((F.col("topic") == "vehicles.raw")
              & F.to_timestamp("d.attributes.updated_at").isNull(), "missing_or_bad_event_time")
    )
    return parsed.withColumn("reason", reason)


def _vehicles(parsed):
    a, r = "d.attributes", "d.relationships"
    v = parsed.filter(
        (F.col("topic") == "vehicles.raw")
        & F.col("event_type").isin(CHANGE_EVENTS)
        & F.col("reason").isNull()
    ).select(
        F.col("d.id").alias("vehicle_id"),
        F.col(f"{a}.label").alias("label"),
        F.col(f"{r}.route.data.id").alias("route_id"),
        F.col(f"{r}.trip.data.id").alias("trip_id"),
        F.col(f"{r}.stop.data.id").alias("stop_id"),
        F.col(f"{a}.direction_id").alias("direction_id"),
        F.col(f"{a}.current_status").alias("current_status"),
        F.col(f"{a}.current_stop_sequence").alias("current_stop_sequence"),
        F.col(f"{a}.latitude").alias("latitude"),
        F.col(f"{a}.longitude").alias("longitude"),
        F.col(f"{a}.bearing").alias("bearing"),
        F.col(f"{a}.occupancy_status").alias("occupancy_status"),
        F.col(f"{a}.revenue").alias("revenue"),
        F.to_timestamp(f"{a}.updated_at").alias("event_time"),
        "received_at", "event_type", "payload_hash", "kafka_partition", "kafka_offset",
    ).withColumn(
        "is_shuttle", F.coalesce(F.col("route_id").startswith("Shuttle-"), F.lit(False))
    ).filter(F.col("revenue") == "REVENUE").select(VEHICLE_COLUMNS)

    return (
        v.withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(["vehicle_id", "payload_hash"])
    )


def _predictions(parsed):
    a, r = "d.attributes", "d.relationships"
    p = parsed.filter(
        (F.col("topic") == "predictions.raw")
        & F.col("event_type").isin(CHANGE_EVENTS)
        & F.col("reason").isNull()
    ).select(
        F.col("d.id").alias("prediction_id"),
        F.col(f"{r}.trip.data.id").alias("trip_id"),
        F.col(f"{r}.route.data.id").alias("route_id"),
        F.col(f"{r}.stop.data.id").alias("stop_id"),
        F.col(f"{r}.vehicle.data.id").alias("vehicle_id"),
        F.col(f"{a}.direction_id").alias("direction_id"),
        F.col(f"{a}.stop_sequence").alias("stop_sequence"),
        F.to_timestamp(f"{a}.arrival_time").alias("arrival_time"),
        F.to_timestamp(f"{a}.departure_time").alias("departure_time"),
        F.col(f"{a}.schedule_relationship").alias("schedule_relationship"),
        F.col(f"{a}.status").alias("status"),
        F.col(f"{a}.revenue").alias("revenue"),
        "received_at", "event_type", "payload_hash", "kafka_partition", "kafka_offset",
    ).filter(F.col("received_at").isNotNull())

    return (
        p.withWatermark("received_at", WATERMARK)
        .dropDuplicatesWithinWatermark(["prediction_id", "payload_hash"])
    )


def _quarantine(parsed):
    return parsed.filter(F.col("reason").isNotNull()).select(
        "topic", "kafka_partition", "kafka_offset", "value", "reason",
        F.current_timestamp().alias("quarantined_at"),
    )


def _write(df, name, target):
    return (
        df.writeStream.format("iceberg")
        .queryName(name)
        .outputMode("append")
        .trigger(processingTime="1 minute")
        .option("checkpointLocation", f"checkpoints/{name}")
        .option("fanout-enabled", "true")
        .toTable(target)
    )


def start_silver(spark):
    _create_tables(spark)
    parsed = _parsed(spark)
    return [
        _write(_vehicles(parsed), "silver_vehicles", SILVER_VEHICLES),
        _write(_predictions(parsed), "silver_predictions", SILVER_PREDICTIONS),
        _write(_quarantine(parsed), "silver_quarantine", QUARANTINE),
    ]