"""Creates the reference tables in PostgreSQL and fills them with sample restaurants and customers.

Run:  python -m foodflow.seed_postgres
"""
import random
from datetime import date, timedelta

import psycopg
from faker import Faker

from foodflow import config

CUISINES = ["Indian", "Italian", "Mexican", "Chinese", "Thai", "American", "Mediterranean", "Japanese"]
# Richmond, VA area ZIP codes
ZIP_CODES = ["23059", "23060", "23219", "23220", "23221", "23223", "23225", "23230", "23233", "23238"]


def connect():
    return psycopg.connect(
        host=config.PG_HOST, port=config.PG_PORT, dbname=config.PG_DB,
        user=config.PG_USER, password=config.PG_PASSWORD or None,
    )


def build_restaurants(fake: Faker, rng: random.Random):
    rows = []
    for i in range(1, config.NUM_RESTAURANTS + 1):
        cuisine = rng.choice(CUISINES)
        prep = rng.randint(10, 25)
        rows.append((
            f"R{i:03d}",
            f"{fake.last_name()}'s {cuisine} Kitchen",
            cuisine,
            "Richmond",
            rng.choice(ZIP_CODES),
            prep,
            prep + rng.randint(20, 30),  # promised delivery time shown in the app
        ))
    return rows


def build_customers(fake: Faker, rng: random.Random):
    rows = []
    for i in range(1, config.NUM_CUSTOMERS + 1):
        rows.append((
            f"C{i:04d}",
            fake.name(),
            fake.unique.email(),
            fake.numerify("804-###-####"),
            rng.choice(ZIP_CODES),
            date(2024, 1, 1) + timedelta(days=rng.randint(0, 700)),
        ))
    return rows


def main():
    fake = Faker("en_US")
    Faker.seed(42)
    rng = random.Random(42)
    ddl = (config.ROOT / "sql" / "01_reference_tables.sql").read_text()

    with connect() as conn, conn.cursor() as cur:
        cur.execute(ddl)
        cur.executemany(
            "INSERT INTO restaurants (restaurant_id, restaurant_name, cuisine, city, zip_code, "
            "avg_prep_minutes, promised_delivery_minutes) VALUES (%s, %s, %s, %s, %s, %s, %s)",
            build_restaurants(fake, rng),
        )
        cur.executemany(
            "INSERT INTO customers (customer_id, full_name, email, phone, zip_code, signup_date) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            build_customers(fake, rng),
        )
        cur.execute("SELECT COUNT(*) FROM restaurants")
        n_rest = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM customers")
        n_cust = cur.fetchone()[0]
    print(f"Seeded PostgreSQL database '{config.PG_DB}': {n_rest} restaurants, {n_cust} customers.")


if __name__ == "__main__":
    main()
