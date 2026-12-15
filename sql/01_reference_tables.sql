-- Reference data for FoodFlow, stored in PostgreSQL.
-- Restaurants and customers change slowly; order events stream through Kafka.

DROP TABLE IF EXISTS customers;
DROP TABLE IF EXISTS restaurants;

CREATE TABLE restaurants (
    restaurant_id              VARCHAR(10)  PRIMARY KEY,
    restaurant_name            VARCHAR(100) NOT NULL,
    cuisine                    VARCHAR(40)  NOT NULL,
    city                       VARCHAR(60)  NOT NULL,
    zip_code                   VARCHAR(10)  NOT NULL,
    avg_prep_minutes           INTEGER      NOT NULL,
    promised_delivery_minutes  INTEGER      NOT NULL,
    created_at                 TIMESTAMP    NOT NULL DEFAULT NOW()
);

CREATE TABLE customers (
    customer_id    VARCHAR(10)  PRIMARY KEY,
    full_name      VARCHAR(100) NOT NULL,
    email          VARCHAR(120) NOT NULL,
    phone          VARCHAR(20)  NOT NULL,
    zip_code       VARCHAR(10)  NOT NULL,
    signup_date    DATE         NOT NULL
);

CREATE INDEX idx_restaurants_zip ON restaurants (zip_code);
CREATE INDEX idx_customers_zip   ON customers (zip_code);
