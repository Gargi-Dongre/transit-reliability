from bronze_ingest import start_bronze
from silver_clean import start_silver
from spark_session import get_spark


def main():
    spark = get_spark("transit_pipeline")
    start_bronze(spark)
    start_silver(spark)
    print("Running queries:", [q.name for q in spark.streams.active])
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()