# Databricks notebook source
# MAGIC %md
# MAGIC # FoodFlow – Gold layer
# MAGIC Builds a star schema from Silver: `gold_fact_orders` plus restaurant, customer and rider dimensions,
# MAGIC and a `gold_restaurant_kpis` table for delivery time, late deliveries and cancellations.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath(".."))

from foodflow import transforms as T

dbutils.widgets.text("volume", "/Volumes/workspace/foodflow/landing")
dbutils.widgets.text("schema", "workspace.foodflow")
volume = dbutils.widgets.get("volume")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

silver = spark.table(f"{schema}.silver_order_events")
restaurants = spark.read.format("delta").load(f"{volume}/reference/restaurants")
customers = spark.read.format("delta").load(f"{volume}/reference/customers")

dim_restaurant = T.build_dim_restaurant(restaurants)
fact_orders = T.build_fact_orders(silver)

gold_tables = {
    "gold_fact_orders": fact_orders,
    "gold_dim_restaurant": dim_restaurant,
    "gold_dim_customer": T.build_dim_customer(customers),
    "gold_dim_rider": T.build_dim_rider(silver),
    "gold_restaurant_kpis": T.build_restaurant_kpis(fact_orders, dim_restaurant),
}

for name, df in gold_tables.items():
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{schema}.{name}")
    print(f"{name}: {spark.table(f'{schema}.{name}').count()} rows")

# COMMAND ----------

display(spark.sql(f"""
    SELECT restaurant_name, cuisine, total_orders, avg_delivery_minutes, late_delivery_pct, cancellation_pct
    FROM {schema}.gold_restaurant_kpis
    ORDER BY total_orders DESC
"""))
