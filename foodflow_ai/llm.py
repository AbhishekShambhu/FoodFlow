"""Small helpers around the free local LLM (Ollama): embeddings, similarity search and chat."""
import numpy as np
import ollama

from foodflow import config

_client = ollama.Client(host=config.OLLAMA_HOST)


def embed(texts: list[str], kind: str) -> np.ndarray:
    """Turns texts into vectors. nomic-embed-text expects a prefix saying whether the text is a document or a query."""
    prefix = "search_document: " if kind == "document" else "search_query: "
    resp = _client.embed(model=config.OLLAMA_EMBED_MODEL, input=[prefix + t for t in texts])
    vectors = np.array(resp.embeddings, dtype=np.float32)
    return vectors / np.linalg.norm(vectors, axis=1, keepdims=True)  # unit length, so a dot product = cosine similarity


def top_k(query_vector: np.ndarray, matrix: np.ndarray, k: int) -> list[tuple[int, float]]:
    scores = matrix @ query_vector
    best = np.argsort(-scores)[:k]
    return [(int(i), float(scores[i])) for i in best]


def chat(system: str, user: str) -> str:
    resp = _client.chat(
        model=config.OLLAMA_CHAT_MODEL,
        messages=[{"role": "system", "content": system}, {"role": "user", "content": user}],
        options={"temperature": 0.1},  # low temperature: stick to the facts given
    )
    return resp.message.content.strip()
