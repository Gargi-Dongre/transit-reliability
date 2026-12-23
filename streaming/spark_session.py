import os

from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()

SPARK_VERSION = "4.0.1"
ICEBERG_VERSION = "1.11.0"
PACKAGES = ",".join([
    f"org.apache.spark:spark-sql-kafka-0-10_2.13:{SPARK_VERSION}",
    f"org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:{ICEBERG_VERSION}",
    f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
])

CATALOG = "glue"
DATABASE = os.environ["GLUE_DATABASE"]
BUCKET = os.environ["LAKE_BUCKET"]
REGION = os.environ.get("AWS_REGION", "us-east-2")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")


def table(name):
    return f"{CATALOG}.{DATABASE}.{name}"


def get_spark(app_name):
    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[3]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", PACKAGES)
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.catalog-impl",
                "org.apache.iceberg.aws.glue.GlueCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", f"s3://{BUCKET}/warehouse")
        .config(f"spark.sql.catalog.{CATALOG}.client.region", REGION)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark