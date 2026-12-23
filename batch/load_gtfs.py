import csv
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, "streaming")
from spark_session import get_spark, table  # noqa: E402

GTFS = Path("data/gtfs")
FILES = ["routes", "trips", "stop_times", "stops", "calendar", "calendar_dates"]


def main():
    spark = get_spark("load_gtfs")
    with open(GTFS / "feed_info.txt", encoding="utf-8") as f:
        feed_version = next(csv.DictReader(f))["feed_version"]
    print("Feed version:", feed_version)

    for name in FILES:
        df = (
            spark.read.option("header", True).csv(str(GTFS / f"{name}.txt"))
            .withColumn("feed_version", F.lit(feed_version))
        )
        df.writeTo(table(f"gtfs_{name}")).using("iceberg").createOrReplace()
        print(f"gtfs_{name}: {spark.table(table(f'gtfs_{name}')).count():,} rows")

    spark.stop()


if __name__ == "__main__":
    main()