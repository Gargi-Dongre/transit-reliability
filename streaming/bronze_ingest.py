from pyspark.sql import functions as F

from spark_session import KAFKA_BOOTSTRAP, get_spark, table

BRONZE = table("bronze_events")
CHECKPOINT = "checkpoints/bronze_events"


def main():
    spark = get_spark("bronze_ingest")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {BRONZE} (
            topic            STRING,
            kafka_partition  INT,
            kafka_offset     BIGINT,
            kafka_timestamp  TIMESTAMP,
            message_key      STRING,
            value            STRING,
            ingested_at      TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (topic, days(kafka_timestamp))
        TBLPROPERTIES (
            'format-version' = '2',
            'write.parquet.compression-codec' = 'zstd'
        )
    """)

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "vehicles.raw,predictions.raw")
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 100000)
        .load()
    )

    bronze = raw.select(
        F.col("topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("key").cast("string").alias("message_key"),
        F.col("value").cast("string").alias("value"),
        F.current_timestamp().alias("ingested_at"),
    )

    query = (
        bronze.writeStream.format("iceberg")
        .outputMode("append")
        .trigger(processingTime="1 minute")
        .option("checkpointLocation", CHECKPOINT)
        .option("fanout-enabled", "true")
        .toTable(BRONZE)
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()