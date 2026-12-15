"""FoodFlow help assistant: RAG over menus and policies, plus an order-status lookup.

1. If the question contains an order ID (O + 10 characters), the order is looked up in serving.fact_orders,
   the Gold table published by the pipeline. This is a simple form of tool calling.
2. The question is embedded and compared with every chunk in ai.knowledge_chunks; the closest ones are kept.
3. The order facts and the chunks are sent to the local LLM, which writes the answer.

Try it:  python -m foodflow_ai.assistant "Is the Paneer Tikka Masala vegetarian?"
"""
import re
import sys

import numpy as np

from foodflow.seed_postgres import connect
from foodflow_ai.llm import chat, embed, top_k

ORDER_ID = re.compile(r"\bO[0-9A-F]{10}\b", re.IGNORECASE)
TOP_K = 4
LATE_CREDIT_MINUTES = 10  # from knowledge/policies.md, "Late deliveries"
LATE_CREDIT_SHARE = 0.20

SYSTEM_PROMPT = """You are the FoodFlow help assistant for a food delivery app.
Answer the customer's question using ONLY the facts in the context.
If the context does not contain the answer, say you don't know and suggest contacting support@foodflow.example.
If an ORDER LOOKUP RESULT is given, questions like "where is my order" mean "what is its status":
answer with the status and times from that result.
When asked for dishes that match something (vegetarian, no nuts), list only the dishes that match.
For allergy questions, also say that kitchens cannot guarantee a dish is allergen-free.
Keep the answer short: two or three sentences. Do not invent dishes, prices, times or policies."""


def get_order(order_id: str) -> dict | None:
    """The 'tool': reads one order from the Gold fact table in PostgreSQL."""
    with connect() as conn, conn.cursor() as cur:
        cur.execute("""
            SELECT o.order_id, o.order_status, r.restaurant_name, o.items_count, o.order_amount,
                   o.placed_at, o.accepted_at, o.picked_up_at, o.delivered_at, o.cancelled_at,
                   o.promised_delivery_minutes, o.delivery_minutes, o.is_late_delivery
            FROM serving.fact_orders o
            LEFT JOIN serving.dim_restaurant r USING (restaurant_id)
            WHERE o.order_id = %s
        """, (order_id.upper(),))
        row = cur.fetchone()
        if row is None:
            return None
        return dict(zip([d.name for d in cur.description], row))


def describe_order(order: dict) -> str:
    fmt = lambda ts: ts.strftime("%Y-%m-%d %H:%M UTC") if ts else None
    lines = [f"Order {order['order_id']} from {order['restaurant_name']}: "
             f"{order['items_count']} items, ${order['order_amount']}. Status: {order['order_status'].replace('_', ' ')}."]
    steps = [("placed", "placed_at"), ("accepted by the restaurant", "accepted_at"),
             ("picked up by the rider", "picked_up_at"), ("delivered", "delivered_at"), ("cancelled", "cancelled_at")]
    lines += [f"It was {label} at {fmt(order[col])}." for label, col in steps if order[col]]
    # Arithmetic is done here, not by the LLM: small models are unreliable at it.
    if order["order_status"] == "delivered":
        over = float(order["delivery_minutes"]) - order["promised_delivery_minutes"]
        if over > 0:
            lines.append(f"It was delivered {over:.0f} minutes after the promised {order['promised_delivery_minutes']} minutes.")
            if over > LATE_CREDIT_MINUTES:
                credit = float(order["order_amount"]) * LATE_CREDIT_SHARE
                lines.append(f"It qualifies for the late-delivery credit of ${credit:.2f} "
                             f"({LATE_CREDIT_SHARE:.0%} of ${order['order_amount']}).")
            else:
                lines.append(f"It does not qualify for the late-delivery credit, which needs more than "
                             f"{LATE_CREDIT_MINUTES} minutes late.")
        else:
            lines.append(f"It was delivered on time, in {order['delivery_minutes']} minutes "
                         f"(promised {order['promised_delivery_minutes']}).")
    elif order["order_status"] == "cancelled":
        mins = (order["cancelled_at"] - order["placed_at"]).total_seconds() / 60
        lines.append(f"It was cancelled {mins:.0f} minutes after it was placed.")
    elif order["order_status"] == "in_progress":
        lines.append(f"Delivery was promised within {order['promised_delivery_minutes']} minutes of placing the order.")
    return " ".join(lines)


def retrieve(question: str) -> list[dict]:
    with connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT chunk_id, title, content, embedding FROM ai.knowledge_chunks")
        rows = cur.fetchall()
    if not rows:
        return []
    matrix = np.array([r[3] for r in rows], dtype=np.float32)
    query = embed([question], kind="query")[0]
    return [{"chunk_id": rows[i][0], "title": rows[i][1], "content": rows[i][2], "score": round(score, 3)}
            for i, score in top_k(query, matrix, TOP_K)]


def ask(question: str) -> dict:
    order_ids = [m.upper() for m in ORDER_ID.findall(question)]
    orders = [get_order(oid) for oid in order_ids]
    order_facts = [describe_order(o) if o else f"No order with ID {oid} was found."
                   for oid, o in zip(order_ids, orders)]

    # With an order lookup, the order facts are the main context, so fewer extra chunks are added.
    chunks = retrieve(question)[: 2 if order_ids else TOP_K]

    prompt = ""
    if order_facts:
        prompt += "ORDER LOOKUP RESULT (live from the FoodFlow database, use this first):\n" + "\n".join(order_facts) + "\n\n"
    prompt += "HELP ARTICLES:\n" + "\n\n".join(c["content"] for c in chunks)
    prompt += f"\n\nCustomer question: {question}"
    return {
        "question": question,
        "answer": chat(SYSTEM_PROMPT, prompt),
        "orders_looked_up": order_ids,
        "order_found": [o is not None for o in orders],
        "sources": [{"chunk_id": c["chunk_id"], "score": c["score"]} for c in chunks],
    }


if __name__ == "__main__":
    result = ask(" ".join(sys.argv[1:]) or "What happens if my order is late?")
    print(result["answer"])
    print("\nsources:", ", ".join(f"{s['chunk_id']} ({s['score']})" for s in result["sources"]))
