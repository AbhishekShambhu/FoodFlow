"""Copies the restaurants and customers tables from PostgreSQL into Delta tables using Spark JDBC.

Run:  python -m foodflow.reference
"""
from pyspark.sql import functions as F

from foodflow import config
from foodflow.spark_session import get_spark

TABLES = ["restaurants", "customers"]


def main():
    spark = get_spark("foodflow-reference")
    for table in TABLES:
        df = (
            spark.read.format("jdbc")
            .option("url", config.PG_JDBC_URL)
            .option("dbtable", f"public.{table}")
            .option("user", config.PG_USER)
            .option("password", config.PG_PASSWORD)
            .option("driver", "org.postgresql.Driver")
            .load()
            .withColumn("exported_at", F.current_timestamp())
        )
        target = config.REFERENCE_DIR / table
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(target))
        print(f"Exported {df.count()} rows: PostgreSQL {table} -> {target}")
    spark.stop()


if __name__ == "__main__":
    main()
