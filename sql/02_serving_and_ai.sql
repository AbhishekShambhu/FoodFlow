-- Serving layer: Gold tables copied into PostgreSQL so the FoodFlow AI app can query them quickly.
CREATE SCHEMA IF NOT EXISTS serving;

CREATE TABLE IF NOT EXISTS serving.fact_orders (
    order_id                  TEXT PRIMARY KEY,
    customer_id               TEXT,
    restaurant_id             TEXT,
    rider_id                  TEXT,
    order_amount              NUMERIC(10, 2),
    items_count               INT,
    delivery_zip              TEXT,
    promised_delivery_minutes INT,
    placed_at                 TIMESTAMPTZ,
    accepted_at               TIMESTAMPTZ,
    picked_up_at              TIMESTAMPTZ,
    delivered_at              TIMESTAMPTZ,
    cancelled_at              TIMESTAMPTZ,
    order_status              TEXT,
    order_date                DATE,
    prep_minutes              NUMERIC(6, 1),
    delivery_minutes          NUMERIC(6, 1),
    is_late_delivery          BOOLEAN
);
CREATE INDEX IF NOT EXISTS idx_fact_orders_restaurant ON serving.fact_orders (restaurant_id);

CREATE TABLE IF NOT EXISTS serving.dim_restaurant (
    restaurant_id             TEXT PRIMARY KEY,
    restaurant_name           TEXT,
    cuisine                   TEXT,
    city                      TEXT,
    zip_code                  TEXT,
    avg_prep_minutes          INT,
    promised_delivery_minutes INT
);

CREATE TABLE IF NOT EXISTS serving.restaurant_kpis (
    restaurant_id        TEXT PRIMARY KEY,
    total_orders         INT,
    delivered_orders     INT,
    cancelled_orders     INT,
    avg_delivery_minutes NUMERIC(6, 1),
    late_deliveries      INT,
    total_revenue        NUMERIC(12, 2),
    late_delivery_pct    NUMERIC(5, 1),
    cancellation_pct     NUMERIC(5, 1),
    restaurant_name      TEXT,
    cuisine              TEXT
);

CREATE TABLE IF NOT EXISTS serving.publish_log (
    published_at TIMESTAMPTZ DEFAULT now(),
    source       TEXT,
    orders       INT
);

-- FoodFlow AI: help-chatbot knowledge with its embeddings (a plain REAL[] column, no extension needed).
CREATE SCHEMA IF NOT EXISTS ai;

CREATE TABLE IF NOT EXISTS ai.knowledge_chunks (
    chunk_id     TEXT PRIMARY KEY,          -- e.g. menu:R001 or policy:refunds
    source       TEXT NOT NULL,             -- menu or policy
    title        TEXT NOT NULL,
    content      TEXT NOT NULL,
    content_hash TEXT NOT NULL,             -- only changed chunks are embedded again
    embedding    REAL[] NOT NULL,
    updated_at   TIMESTAMPTZ DEFAULT now()
);
