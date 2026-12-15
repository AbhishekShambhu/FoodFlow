# FoodFlow – Real-Time Food Delivery Pipeline (Kafka + Databricks)

A personal data engineering project that simulates a food delivery app and builds a
streaming pipeline with a **Bronze / Silver / Gold** (medallion) design.

Everything uses free tools: Kafka, PySpark, PostgreSQL and Airflow run on a laptop,
and the Silver and Gold layers run in **Databricks Free Edition**.

## Architecture

```mermaid
flowchart LR
    P[Python producer<br/>simulated orders] -->|JSON events| K[(Kafka topic<br/>foodflow.order_events)]
    K -->|Spark Structured Streaming| B[(Bronze Delta table<br/>raw events)]
    PG[(PostgreSQL<br/>restaurants, customers)] -->|Spark JDBC| R[(Reference Delta tables)]
    B -->|upload new files| V[/Databricks Volume/]
    R -->|upload new files| V
    V --> S[(Silver<br/>deduplicated, masked, enriched)]
    S --> G[(Gold star schema<br/>fact_orders, dims, KPIs)]
    A{{Airflow DAG}} -.orchestrates.-> B
    A -.-> R
    A -.-> V
    A -.triggers Databricks job.-> S
```

| Layer | Where | What happens |
|---|---|---|
| **Source** | Laptop | A Python producer creates order events (placed, accepted, picked up, delivered, cancelled) and sends them to Kafka. It also sends some **duplicates** and **late events** on purpose. |
| **Bronze** | Laptop (PySpark) | Spark Structured Streaming reads Kafka and saves each message **unchanged** in a Delta table, with Kafka offsets tracked in a checkpoint. |
| **Reference** | Laptop (PostgreSQL → PySpark) | Restaurants and customers are copied from PostgreSQL with Spark JDBC. |
| **Silver** | Databricks | Removes duplicates (watermark + `dropDuplicatesWithinWatermark`), validates events, masks customer phone and email, flags late events, adds restaurant details. |
| **Gold** | Databricks | Star schema: `fact_orders` with `dim_restaurant`, `dim_customer`, `dim_rider`, plus `restaurant_kpis` (average delivery time, late deliveries, cancellations). |
| **Orchestration** | Laptop (Airflow) | Hourly DAG: Bronze ingest + reference export → upload to Databricks → run the Databricks job. Falls back to running Silver/Gold locally if Databricks is not configured. |

## Tech stack

Python · Apache Kafka · PySpark (Structured Streaming, Spark SQL) · Delta Lake · PostgreSQL ·
Apache Airflow · Databricks (Free Edition, Unity Catalog Volumes, Jobs)

## Project layout

```
foodflow/
  producer.py            Simulated app -> Kafka
  seed_postgres.py       Creates and fills the PostgreSQL reference tables
  bronze.py              Kafka -> Bronze Delta (Structured Streaming)
  reference.py           PostgreSQL -> Delta (Spark JDBC)
  transforms.py          Silver and Gold logic, shared by local runs and Databricks
  local_silver_gold.py   Runs Silver and Gold on the laptop
  databricks_upload.py   Uploads new Bronze/reference files to a Databricks Volume
  databricks_run_job.py  Starts the Databricks job and waits for it
databricks/
  00_setup.sql           Creates the schema and Volume (run once)
  01_silver.py           Silver notebook
  02_gold.py             Gold notebook
airflow/dags/
  foodflow_pipeline.py   The Airflow DAG
sql/
  01_reference_tables.sql
```

## Sample results

From a test run of about 850 events:

- 870 raw events in Bronze, 849 after removing duplicates in Silver (37 arrived late)
- 246 orders in `fact_orders`: delivered, cancelled and in progress
- Average delivery time about 37 minutes; late deliveries measured against each restaurant's promised time

## How to run it

See **[SETUP.md](SETUP.md)** for step-by-step instructions.
