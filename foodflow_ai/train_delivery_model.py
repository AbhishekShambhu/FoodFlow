"""Trains a delivery-time model on past orders from the Gold layer (serving.fact_orders in PostgreSQL).

Target:   delivery_minutes (placed -> delivered) of delivered orders
Features: only what is known when the order is placed: restaurant prep time and promise, cuisine,
          number of items and order amount. Hour of day is left out on purpose: the simulator compresses
          time, so the training orders cover only a few hours and the model would learn a false trend.
A linear model (Ridge regression) is used: with 5-fold cross-validation it beat a random forest on this data,
and it is easy to explain. It is compared with a baseline that always guesses the average,
then saved to models/delivery_time.joblib and logged in ai.model_runs.

Run:  python -m foodflow_ai.train_delivery_model
"""
import json

import joblib
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.dummy import DummyRegressor
from sklearn.linear_model import Ridge
from sklearn.model_selection import cross_val_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

from foodflow import config
from foodflow.seed_postgres import connect

NUMERIC = ["avg_prep_minutes", "promised_delivery_minutes", "items_count", "order_amount"]
CATEGORICAL = ["cuisine"]
MODEL_PATH = config.MODEL_DIR / "delivery_time.joblib"
MIN_ORDERS = 30


def load_training_data() -> pd.DataFrame:
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT r.avg_prep_minutes, o.promised_delivery_minutes, o.items_count,
                   o.order_amount::float AS order_amount,
                   r.cuisine, o.delivery_minutes::float AS delivery_minutes
            FROM serving.fact_orders o
            JOIN serving.dim_restaurant r USING (restaurant_id)
            WHERE o.order_status = 'delivered'
        """)
        return pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])


def build_model() -> Pipeline:
    return Pipeline([
        ("prepare", ColumnTransformer([
            ("cuisine", OneHotEncoder(handle_unknown="ignore"), CATEGORICAL),
        ], remainder="passthrough")),
        ("ridge", Ridge(alpha=1.0)),
    ])


def main():
    df = load_training_data()
    if len(df) < MIN_ORDERS:
        raise SystemExit(f"Only {len(df)} delivered orders; need at least {MIN_ORDERS}. Run the pipeline longer.")

    X, y = df[CATEGORICAL + NUMERIC], df["delivery_minutes"]
    cv_mae = lambda m: -cross_val_score(m, X, y, cv=5, scoring="neg_mean_absolute_error").mean()
    mae, baseline_mae = cv_mae(build_model()), cv_mae(DummyRegressor(strategy="mean"))

    model = build_model().fit(X, y)  # final model uses every order
    config.MODEL_DIR.mkdir(exist_ok=True)
    joblib.dump({"model": model, "features": CATEGORICAL + NUMERIC, "mae_minutes": round(mae, 2)}, MODEL_PATH)

    metrics = {"orders": len(df), "cv_folds": 5,
               "mae_minutes": round(mae, 2), "baseline_mae_minutes": round(baseline_mae, 2)}
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS ai.model_runs (
                trained_at TIMESTAMPTZ DEFAULT now(), model TEXT, metrics JSONB)
        """)
        cur.execute("INSERT INTO ai.model_runs (model, metrics) VALUES (%s, %s)",
                    ("delivery_time_ridge", json.dumps(metrics)))
    print(f"Trained on {len(df)} delivered orders. Cross-validated error: {mae:.1f} minutes on average "
          f"(guessing the average: {baseline_mae:.1f}). Saved {MODEL_PATH.relative_to(config.ROOT)}")


if __name__ == "__main__":
    main()
