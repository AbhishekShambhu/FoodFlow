"""FoodFlow AI web service.

  POST /ask                  help chatbot (RAG + order lookup), answered by the local LLM
  GET  /orders/{order_id}    order status straight from the Gold fact table
  POST /predict              delivery-time estimate for a new order
  GET  /health               what data and model the service is using

Run:  .venv/bin/uvicorn foodflow_ai.api:app --port 8000
Then open http://localhost:8000/docs to try every endpoint in the browser.
"""
import joblib
import pandas as pd
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from foodflow import config
from foodflow.seed_postgres import connect
from foodflow_ai import assistant
from foodflow_ai.train_delivery_model import MODEL_PATH

app = FastAPI(title="FoodFlow AI", description="Help chatbot, order status and delivery-time prediction "
                                                "on top of the FoodFlow data pipeline. Runs fully on free, local tools.")


class Question(BaseModel):
    question: str = Field(..., examples=["Is the Paneer Tikka Masala vegetarian?"])


class NewOrder(BaseModel):
    restaurant_id: str = Field(..., examples=["R001"])
    items_count: int = Field(..., ge=1, le=50, examples=[3])
    order_amount: float = Field(..., gt=0, examples=[42.5])


def _load_model():
    if not MODEL_PATH.exists():
        raise HTTPException(503, "No model yet. Run: python -m foodflow_ai.train_delivery_model")
    return joblib.load(MODEL_PATH)


@app.get("/health")
def health():
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT published_at, source, orders FROM serving.publish_log ORDER BY published_at DESC LIMIT 1")
        published = cur.fetchone()
        cur.execute("SELECT COUNT(*) FROM ai.knowledge_chunks")
        chunks = cur.fetchone()[0]
    return {
        "gold_published_at": published[0] if published else None,
        "gold_source": published[1] if published else None,
        "orders": published[2] if published else 0,
        "knowledge_chunks": chunks,
        "chat_model": config.OLLAMA_CHAT_MODEL,
        "embedding_model": config.OLLAMA_EMBED_MODEL,
        "delivery_model_ready": MODEL_PATH.exists(),
    }


@app.post("/ask")
def ask(q: Question):
    return assistant.ask(q.question)


@app.get("/orders/{order_id}")
def order_status(order_id: str):
    order = assistant.get_order(order_id)
    if order is None:
        raise HTTPException(404, f"Order {order_id} not found")
    return {**order, "summary": assistant.describe_order(order)}


@app.post("/predict")
def predict(order: NewOrder):
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT restaurant_name, cuisine, avg_prep_minutes, promised_delivery_minutes "
                    "FROM serving.dim_restaurant WHERE restaurant_id = %s", (order.restaurant_id.upper(),))
        row = cur.fetchone()
    if row is None:
        raise HTTPException(404, f"Restaurant {order.restaurant_id} not found")
    name, cuisine, prep, promised = row

    saved = _load_model()
    features = pd.DataFrame([{
        "cuisine": cuisine, "avg_prep_minutes": prep, "promised_delivery_minutes": promised,
        "items_count": order.items_count, "order_amount": order.order_amount,
    }])[saved["features"]]
    minutes = float(saved["model"].predict(features)[0])
    return {
        "restaurant": name,
        "predicted_delivery_minutes": round(minutes),
        "typical_error_minutes": saved["mae_minutes"],
        "promised_delivery_minutes": promised,
        "likely_late": minutes > promised,
    }
