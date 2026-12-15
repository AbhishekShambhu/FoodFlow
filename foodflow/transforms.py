"""Silver and Gold logic for FoodFlow.

This file only uses PySpark, so the same functions run on your Mac (foodflow/local_silver_gold.py)
and in the Databricks notebooks (databricks/01_silver.py and 02_gold.py).
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("restaurant_id", StringType()),
    StructField("rider_id", StringType()),
    StructField("event_time", StringType()),
    StructField("sent_at", StringType()),
    StructField("amount", DoubleType()),
    StructField("items_count", IntegerType()),
    StructField("customer_phone", StringType()),
    StructField("customer_email", StringType()),
    StructField("delivery_zip", StringType()),
])

EVENT_TYPES = ["order_placed", "restaurant_accepted", "rider_picked_up", "order_delivered", "order_cancelled"]

# An event counts as "late" if it reached Kafka more than this many minutes after it happened
LATE_ARRIVAL_MINUTES = 5
# Events arriving more than this long after the newest event seen are dropped by the watermark
WATERMARK = "2 hours"


# ---------------------------------------------------------------- Silver

def parse_bronze(bronze: DataFrame) -> DataFrame:
    """Turns the raw JSON text from Bronze into typed columns."""
    parsed = bronze.select(
        F.from_json("raw_json", EVENT_SCHEMA).alias("e"),
        "kafka_timestamp",
        "ingested_at",
    ).select("e.*", "kafka_timestamp", "ingested_at")
    return (
        parsed
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("sent_at", F.to_timestamp("sent_at"))
    )


def remove_duplicates(events: DataFrame) -> DataFrame:
    """Drops events with an event_id already seen. The watermark lets Spark forget old IDs."""
    return events.withWatermark("event_time", WATERMARK).dropDuplicatesWithinWatermark(["event_id"])


def clean_events(events: DataFrame, restaurants: DataFrame) -> DataFrame:
    """Validates, masks customer PII, flags late events and adds restaurant details."""
    valid = events.filter(
        F.col("event_id").isNotNull()
        & F.col("order_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("event_type").isin(EVENT_TYPES)
    )
    masked = (
        valid
        .withColumn("customer_phone_masked", F.concat(F.lit("***-***-"), F.substring("customer_phone", -4, 4)))
        .withColumn("customer_email_hash", F.sha2(F.lower(F.trim("customer_email")), 256))
        .drop("customer_phone", "customer_email")
    )
    flagged = masked.withColumn(
        "is_late_arrival",
        (F.unix_timestamp("sent_at") - F.unix_timestamp("event_time")) > LATE_ARRIVAL_MINUTES * 60,
    )
    restaurant_cols = restaurants.select(
        "restaurant_id", "restaurant_name", "cuisine", "promised_delivery_minutes"
    )
    return flagged.join(restaurant_cols, "restaurant_id", "left")


def build_silver(bronze: DataFrame, restaurants: DataFrame) -> DataFrame:
    return clean_events(remove_duplicates(parse_bronze(bronze)), restaurants)


# ---------------------------------------------------------------- Gold

def _time_of(event_type: str):
    return F.min(F.when(F.col("event_type") == event_type, F.col("event_time")))


def build_fact_orders(silver: DataFrame) -> DataFrame:
    """One row per order with the time of each step and the delivery result."""
    orders = silver.groupBy("order_id").agg(
        F.first("customer_id", ignorenulls=True).alias("customer_id"),
        F.first("restaurant_id", ignorenulls=True).alias("restaurant_id"),
        F.max("rider_id").alias("rider_id"),
        F.max("amount").alias("order_amount"),
        F.max("items_count").alias("items_count"),
        F.first("delivery_zip", ignorenulls=True).alias("delivery_zip"),
        F.first("promised_delivery_minutes", ignorenulls=True).alias("promised_delivery_minutes"),
        _time_of("order_placed").alias("placed_at"),
        _time_of("restaurant_accepted").alias("accepted_at"),
        _time_of("rider_picked_up").alias("picked_up_at"),
        _time_of("order_delivered").alias("delivered_at"),
        _time_of("order_cancelled").alias("cancelled_at"),
    )
    minutes = lambda end, start: F.round((F.unix_timestamp(end) - F.unix_timestamp(start)) / 60, 1)
    return (
        orders
        .withColumn(
            "order_status",
            F.when(F.col("delivered_at").isNotNull(), "delivered")
            .when(F.col("cancelled_at").isNotNull(), "cancelled")
            .otherwise("in_progress"),
        )
        .withColumn("order_date", F.to_date("placed_at"))
        .withColumn("prep_minutes", minutes("picked_up_at", "accepted_at"))
        .withColumn("delivery_minutes", minutes("delivered_at", "placed_at"))
        .withColumn(
            "is_late_delivery",
            F.when(F.col("delivered_at").isNull(), None)
            .otherwise(F.col("delivery_minutes") > F.col("promised_delivery_minutes")),
        )
    )


def build_dim_restaurant(restaurants: DataFrame) -> DataFrame:
    return restaurants.select(
        "restaurant_id", "restaurant_name", "cuisine", "city", "zip_code",
        "avg_prep_minutes", "promised_delivery_minutes",
    )


def build_dim_customer(customers: DataFrame) -> DataFrame:
    """Customer dimension with PII masked: no names, emails or full phone numbers."""
    return customers.select(
        "customer_id",
        F.sha2(F.lower(F.trim("email")), 256).alias("customer_email_hash"),
        F.concat(F.lit("***-***-"), F.substring("phone", -4, 4)).alias("customer_phone_masked"),
        "zip_code",
        "signup_date",
    )


def build_dim_rider(silver: DataFrame) -> DataFrame:
    return (
        silver.filter(F.col("rider_id").isNotNull())
        .groupBy("rider_id")
        .agg(
            F.min("event_time").alias("first_seen_at"),
            F.countDistinct("order_id").alias("orders_handled"),
        )
    )


def build_restaurant_kpis(fact_orders: DataFrame, dim_restaurant: DataFrame) -> DataFrame:
    """Delivery time, late deliveries and cancellations per restaurant."""
    kpis = fact_orders.groupBy("restaurant_id").agg(
        F.count("*").alias("total_orders"),
        F.sum(F.when(F.col("order_status") == "delivered", 1).otherwise(0)).alias("delivered_orders"),
        F.sum(F.when(F.col("order_status") == "cancelled", 1).otherwise(0)).alias("cancelled_orders"),
        F.round(F.avg("delivery_minutes"), 1).alias("avg_delivery_minutes"),
        F.sum(F.when(F.col("is_late_delivery"), 1).otherwise(0)).alias("late_deliveries"),
        F.round(F.sum("order_amount"), 2).alias("total_revenue"),
    )
    return (
        kpis
        .withColumn("late_delivery_pct",
                    F.round(100 * F.col("late_deliveries") / F.greatest(F.col("delivered_orders"), F.lit(1)), 1))
        .withColumn("cancellation_pct",
                    F.round(100 * F.col("cancelled_orders") / F.col("total_orders"), 1))
        .join(dim_restaurant.select("restaurant_id", "restaurant_name", "cuisine"), "restaurant_id", "left")
        .orderBy(F.desc("total_orders"))
    )
