# Databricks notebook source
# MAGIC %md
# MAGIC # FoodFlow – Silver layer
# MAGIC Reads new raw events from the Bronze Delta table in the `landing` Volume with **Spark Structured Streaming**,
# MAGIC then removes duplicates, masks customer PII, flags late events and adds restaurant details.
# MAGIC Uses `availableNow`, so each run processes only the new Bronze rows and then stops.

# COMMAND ----------

import os
import sys

# Lets this notebook import foodflow/transforms.py from the repo (Git folder)
sys.path.append(os.path.abspath(".."))

from foodflow import transforms as T

dbutils.widgets.text("volume", "/Volumes/workspace/foodflow/landing")
dbutils.widgets.text("schema", "workspace.foodflow")
volume = dbutils.widgets.get("volume")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

restaurants = spark.read.format("delta").load(f"{volume}/reference/restaurants")
bronze = spark.readStream.format("delta").load(f"{volume}/bronze/order_events")

silver = T.build_silver(bronze, restaurants)

(
    silver.writeStream
    .option("checkpointLocation", f"{volume}/_checkpoints/silver_order_events")
    .trigger(availableNow=True)
    .toTable(f"{schema}.silver_order_events")
    .awaitTermination()
)

# COMMAND ----------

display(spark.sql(f"""
    SELECT event_type, COUNT(*) AS events, SUM(CAST(is_late_arrival AS INT)) AS late_events
    FROM {schema}.silver_order_events
    GROUP BY event_type
    ORDER BY events DESC
"""))
