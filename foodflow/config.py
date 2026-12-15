"""Settings for the local parts of FoodFlow, read from the .env file."""
import getpass
import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

# Kafka
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "foodflow.order_events")

# PostgreSQL
PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "foodflow")
PG_USER = os.getenv("PG_USER") or getpass.getuser()
PG_PASSWORD = os.getenv("PG_PASSWORD", "")
PG_JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

# Local data lake
LAKE_DIR = (ROOT / os.getenv("LAKE_DIR", "data/lake")).resolve()
BRONZE_PATH = LAKE_DIR / "bronze" / "order_events"
REFERENCE_DIR = LAKE_DIR / "reference"
SILVER_PATH = LAKE_DIR / "silver" / "order_events"
GOLD_DIR = LAKE_DIR / "gold"
CHECKPOINT_DIR = LAKE_DIR / "_checkpoints"

# Databricks
DATABRICKS_VOLUME = os.getenv("DATABRICKS_VOLUME", "/Volumes/workspace/foodflow/landing")
DATABRICKS_JOB_ID = os.getenv("DATABRICKS_JOB_ID", "")

# FoodFlow AI (local LLM through Ollama)
OLLAMA_HOST = os.getenv("OLLAMA_HOST", "http://localhost:11434")
OLLAMA_CHAT_MODEL = os.getenv("OLLAMA_CHAT_MODEL", "llama3.2")
OLLAMA_EMBED_MODEL = os.getenv("OLLAMA_EMBED_MODEL", "nomic-embed-text")
MODEL_DIR = ROOT / "models"
KNOWLEDGE_DIR = ROOT / "knowledge"


def databricks_configured() -> bool:
    return bool(os.getenv("DATABRICKS_HOST") and DATABRICKS_JOB_ID)


# Size of the simulated business
NUM_RESTAURANTS = 20
NUM_CUSTOMERS = 200
NUM_RIDERS = 30
