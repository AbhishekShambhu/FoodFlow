"""FoodFlow chat page: a simple chatbot UI (Flask) for trying FoodFlow AI in the browser.

It calls the same assistant as the FastAPI service (RAG + order lookup + local LLM).

Run:  .venv/bin/python -m foodflow_ai.chat_app
Then open http://localhost:5050
"""
from flask import Flask, jsonify, render_template, request

from foodflow import config
from foodflow.seed_postgres import connect
from foodflow_ai import assistant

app = Flask(__name__)


def sample_orders() -> dict:
    """Real order IDs from the Gold data, so the example questions always work."""
    queries = {
        "late": "SELECT order_id FROM serving.fact_orders "
                "WHERE delivery_minutes > promised_delivery_minutes + 10 ORDER BY placed_at DESC LIMIT 1",
        "in_progress": "SELECT order_id FROM serving.fact_orders "
                       "WHERE order_status = 'in_progress' ORDER BY placed_at DESC LIMIT 1",
    }
    found = {}
    with connect() as conn, conn.cursor() as cur:
        for name, sql in queries.items():
            cur.execute(sql)
            row = cur.fetchone()
            found[name] = row[0] if row else None
    return found


def data_status() -> dict:
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT published_at, source, orders FROM serving.publish_log ORDER BY published_at DESC LIMIT 1")
        row = cur.fetchone()
    if not row:
        return {"orders": 0, "source": "none", "published": "never"}
    return {"orders": row[2], "source": row[1], "published": row[0].strftime("%b %d, %H:%M")}


@app.get("/")
def chat_page():
    orders = sample_orders()
    examples = [
        "Is the Paneer Tikka Masala vegetarian?",
        "What happens if my order arrives late?",
        "Can I cancel after the rider picked up my food?",
        "Do you deliver to New York?",
    ]
    if orders["late"]:
        examples.insert(1, f"My order {orders['late']} was late, do I get a credit?")
    if orders["in_progress"]:
        examples.insert(2, f"Where is my order {orders['in_progress']}?")
    return render_template("chat.html", examples=examples, status=data_status(), model=config.OLLAMA_CHAT_MODEL)


@app.post("/chat")
def chat():
    message = (request.get_json(silent=True) or {}).get("message", "").strip()
    if not message:
        return jsonify(error="Please type a question."), 400
    if len(message) > 500:
        return jsonify(error="Please keep questions under 500 characters."), 400
    try:
        result = assistant.ask(message)
    except Exception as exc:  # most often: Ollama or PostgreSQL is not running
        return jsonify(error=f"The assistant is unavailable: {exc.__class__.__name__}. "
                             "Check that Ollama and PostgreSQL are running."), 503
    return jsonify(result)


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5050, debug=False)
