"""Runs the Silver and Gold layers on your Mac, using the same code as the Databricks notebooks.
Useful for testing before uploading to Databricks.

Run:  python -m foodflow.local_silver_gold
"""
from foodflow import config
from foodflow import transforms as T
from foodflow.spark_session import get_spark


def main():
    spark = get_spark("foodflow-silver-gold")
    restaurants = spark.read.format("delta").load(str(config.REFERENCE_DIR / "restaurants"))
    customers = spark.read.format("delta").load(str(config.REFERENCE_DIR / "customers"))

    # Silver: incremental streaming read of new Bronze rows, then stop
    bronze = spark.readStream.format("delta").load(str(config.BRONZE_PATH))
    (
        T.build_silver(bronze, restaurants)
        .writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", str(config.CHECKPOINT_DIR / "silver"))
        .trigger(availableNow=True)
        .start(str(config.SILVER_PATH))
        .awaitTermination()
    )
    silver = spark.read.format("delta").load(str(config.SILVER_PATH))
    bronze_count = spark.read.format("delta").load(str(config.BRONZE_PATH)).count()
    print(f"Silver: {silver.count()} clean events from {bronze_count} raw Bronze events "
          f"({silver.filter('is_late_arrival').count()} arrived late).")

    # Gold: rebuild the reporting tables from Silver
    dim_restaurant = T.build_dim_restaurant(restaurants)
    fact_orders = T.build_fact_orders(silver)
    gold_tables = {
        "fact_orders": fact_orders,
        "dim_restaurant": dim_restaurant,
        "dim_customer": T.build_dim_customer(customers),
        "dim_rider": T.build_dim_rider(silver),
        "restaurant_kpis": T.build_restaurant_kpis(fact_orders, dim_restaurant),
    }
    for name, df in gold_tables.items():
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(str(config.GOLD_DIR / name))
        print(f"Gold: {name} -> {df.count()} rows")

    print("\nTop restaurants by orders:")
    spark.read.format("delta").load(str(config.GOLD_DIR / "restaurant_kpis")).select(
        "restaurant_name", "total_orders", "avg_delivery_minutes", "late_delivery_pct", "cancellation_pct"
    ).show(5, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
