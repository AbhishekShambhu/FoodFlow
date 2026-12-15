-- Databricks notebook source
-- MAGIC %md
-- MAGIC # FoodFlow setup (run once)
-- MAGIC Creates the `foodflow` schema and the `landing` Volume that your Mac uploads Bronze files into.
-- MAGIC Databricks Free Edition gives you a catalog called `workspace`.

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS workspace.foodflow
COMMENT 'FoodFlow food delivery pipeline';

-- COMMAND ----------

CREATE VOLUME IF NOT EXISTS workspace.foodflow.landing
COMMENT 'Bronze and reference Delta files uploaded from the local Kafka + PySpark pipeline';

-- COMMAND ----------

SHOW VOLUMES IN workspace.foodflow;
