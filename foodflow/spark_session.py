"""Creates a local Spark session with Delta Lake, the Kafka connector and the PostgreSQL driver."""
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

EXTRA_PACKAGES = [
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
    "org.postgresql:postgresql:42.7.4",
]


def get_spark(app_name: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder, extra_packages=EXTRA_PACKAGES).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
