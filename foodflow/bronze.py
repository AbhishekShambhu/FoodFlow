"""Bronze layer: reads order events from Kafka with Spark Structured Streaming and saves them
unchanged into a Delta Lake table on your Mac.

Run continuously (Ctrl+C to stop):   python -m foodflow.bronze
Read what is waiting, then stop:     python -m foodflow.bronze --available-now   (used by Airflow)

Kafka offsets are tracked in the checkpoint folder, so each run picks up where the last one ended.
"""
import argparse

from pyspark.sql import functions as F

from foodflow import config
from foodflow.spark_session import get_spark


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--available-now", action="store_true",
                        help="Process all events waiting in Kafka, then stop.")
    args = parser.parse_args()

    spark = get_spark("foodflow-bronze")

    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
        .option("subscribe", config.KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Keep the raw message exactly as it arrived, plus Kafka metadata for lineage
    bronze = kafka_stream.select(
        F.col("key").cast("string").alias("message_key"),
        F.col("value").cast("string").alias("raw_json"),
        "topic",
        "partition",
        "offset",
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("ingested_at"),
    )

    writer = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(config.CHECKPOINT_DIR / "bronze"))
    )
    writer = writer.trigger(availableNow=True) if args.available_now else writer.trigger(processingTime="10 seconds")

    query = writer.start(str(config.BRONZE_PATH))
    print(f"Bronze stream started: Kafka topic '{config.KAFKA_TOPIC}' -> {config.BRONZE_PATH}")
    query.awaitTermination()

    total = spark.read.format("delta").load(str(config.BRONZE_PATH)).count()
    print(f"Bronze table now has {total} raw events.")
    spark.stop()


if __name__ == "__main__":
    main()
