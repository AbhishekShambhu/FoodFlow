"""Builds the help-chatbot knowledge base and stores it, with embeddings, in PostgreSQL (ai.knowledge_chunks).

Chunks:
  - one per restaurant, from the serving tables the pipeline publishes (name, cuisine, menu, recent KPIs)
  - one per section of knowledge/policies.md

Only new or changed chunks are sent to the embedding model, so repeated runs are quick.
Run:  python -m foodflow_ai.build_knowledge
"""
import hashlib
import json

from foodflow import config
from foodflow.seed_postgres import connect
from foodflow_ai.llm import embed


def menu_text(items: list[dict]) -> str:
    lines = []
    for i in items:
        veg = "vegetarian" if i["vegetarian"] else "not vegetarian"
        allergens = ", ".join(i["allergens"]) if i["allergens"] else "none listed"
        lines.append(f"- {i['dish']}: ${i['price']:.2f}, {veg}, spice {i['spice']}, allergens: {allergens}")
    veg = [i["dish"] for i in items if i["vegetarian"]]
    non_veg = [i["dish"] for i in items if not i["vegetarian"]]
    lines.append(f"Vegetarian dishes: {', '.join(veg)}. Not vegetarian: {', '.join(non_veg)}.")
    return "\n".join(lines)


def restaurant_chunks(cur) -> list[dict]:
    menus = json.loads((config.KNOWLEDGE_DIR / "menus.json").read_text())
    cur.execute("""
        SELECT r.restaurant_id, r.restaurant_name, r.cuisine, r.city, r.zip_code,
               r.avg_prep_minutes, r.promised_delivery_minutes,
               k.total_orders, k.avg_delivery_minutes, k.late_delivery_pct, k.cancellation_pct
        FROM serving.dim_restaurant r
        LEFT JOIN serving.restaurant_kpis k USING (restaurant_id)
        ORDER BY r.restaurant_id
    """)
    chunks = []
    for (rid, name, cuisine, city, zip_code, prep, promised,
         orders, avg_delivery, late_pct, cancel_pct) in cur.fetchall():
        performance = (
            f"Recent performance: {orders} orders, average delivery {avg_delivery} minutes, "
            f"{late_pct}% delivered late, {cancel_pct}% cancelled."
            if orders else "No recent orders yet."
        )
        article = "an" if cuisine[0] in "AEIOU" else "a"
        content = (
            f"{name} (restaurant ID {rid}) is {article} {cuisine} restaurant in {city}, ZIP {zip_code}. "
            f"Food is usually ready in about {prep} minutes and delivery is promised within {promised} minutes. "
            f"{performance}\nMenu:\n{menu_text(menus[cuisine])}"
        )
        chunks.append({"chunk_id": f"menu:{rid}", "source": "menu", "title": name, "content": content})
    return chunks


def policy_chunks() -> list[dict]:
    text = (config.KNOWLEDGE_DIR / "policies.md").read_text()
    chunks = []
    for section in text.split("\n## ")[1:]:
        title, _, body = section.partition("\n")
        slug = title.strip().lower().replace(" ", "-")
        chunks.append({"chunk_id": f"policy:{slug}", "source": "policy", "title": title.strip(),
                       "content": f"{title.strip()}: {body.strip()}"})
    return chunks


def main():
    with connect() as conn, conn.cursor() as cur:
        cur.execute((config.ROOT / "sql" / "02_serving_and_ai.sql").read_text())
        chunks = restaurant_chunks(cur) + policy_chunks()
        for c in chunks:
            c["content_hash"] = hashlib.sha256(c["content"].encode()).hexdigest()

        cur.execute("SELECT chunk_id, content_hash FROM ai.knowledge_chunks")
        stored = dict(cur.fetchall())
        changed = [c for c in chunks if stored.get(c["chunk_id"]) != c["content_hash"]]

        if changed:
            vectors = embed([c["content"] for c in changed], kind="document")
            for c, v in zip(changed, vectors):
                cur.execute("""
                    INSERT INTO ai.knowledge_chunks (chunk_id, source, title, content, content_hash, embedding)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (chunk_id) DO UPDATE SET
                        source = EXCLUDED.source, title = EXCLUDED.title, content = EXCLUDED.content,
                        content_hash = EXCLUDED.content_hash, embedding = EXCLUDED.embedding, updated_at = now()
                """, (c["chunk_id"], c["source"], c["title"], c["content"], c["content_hash"], v.tolist()))

        current = [c["chunk_id"] for c in chunks]
        cur.execute("DELETE FROM ai.knowledge_chunks WHERE NOT (chunk_id = ANY(%s))", (current,))
        print(f"Knowledge base: {len(chunks)} chunks, {len(changed)} embedded with {config.OLLAMA_EMBED_MODEL}, "
              f"{cur.rowcount} removed.")


if __name__ == "__main__":
    main()
