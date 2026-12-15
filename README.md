# FoodFlow – Real-Time Food Delivery Pipeline + FoodFlow AI

A personal data engineering project that simulates a food delivery app and builds a
streaming pipeline with a **Bronze / Silver / Gold** (medallion) design.

Everything uses free tools: Kafka, PySpark, PostgreSQL and Airflow run on a laptop,
and the Silver and Gold layers run in **Databricks Free Edition**.

**FoodFlow AI** continues the pipeline: the Gold tables are published to PostgreSQL and used by a
help chatbot (RAG with a free local LLM), an order-status lookup and a delivery-time prediction model,
all served through FastAPI. No cloud AI service or API key is needed.

## Architecture

> **Detailed diagrams:** [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) has the full end-to-end flowchart,
> the Airflow task graph, a step-by-step chatbot request and the data model.

```mermaid
flowchart LR
    P[Python producer<br/>simulated orders] -->|JSON events| K[(Kafka topic<br/>foodflow.order_events)]
    K -->|Spark Structured Streaming| B[(Bronze Delta table<br/>raw events)]
    PG[(PostgreSQL<br/>restaurants, customers)] -->|Spark JDBC| R[(Reference Delta tables)]
    B -->|upload new files| V[/Databricks Volume/]
    R -->|upload new files| V
    V --> S[(Silver<br/>deduplicated, masked, enriched)]
    S --> G[(Gold star schema<br/>fact_orders, dims, KPIs)]
    A{{Airflow DAG}} -.orchestrates.-> B
    A -.-> R
    A -.-> V
    A -.triggers Databricks job.-> S
    G -->|publish| SV[(PostgreSQL serving layer<br/>orders, restaurants, KPIs)]
    SV --> KB[(Knowledge chunks<br/>+ embeddings)]
    SV --> ML[Delivery-time model<br/>scikit-learn]
    KB --> API[FastAPI /ask /orders /predict<br/>+ Flask chat page]
    SV --> API
    ML --> API
    LLM[Ollama<br/>Llama 3.2 + nomic-embed-text] <--> API
    A -.publish, re-embed, retrain.-> SV
```

| Layer | Where | What happens |
|---|---|---|
| **Source** | Laptop | A Python producer creates order events (placed, accepted, picked up, delivered, cancelled) and sends them to Kafka. It also sends some **duplicates** and **late events** on purpose. |
| **Bronze** | Laptop (PySpark) | Spark Structured Streaming reads Kafka and saves each message **unchanged** in a Delta table, with Kafka offsets tracked in a checkpoint. |
| **Reference** | Laptop (PostgreSQL → PySpark) | Restaurants and customers are copied from PostgreSQL with Spark JDBC. |
| **Silver** | Databricks | Removes duplicates (watermark + `dropDuplicatesWithinWatermark`), validates events, masks customer phone and email, flags late events, adds restaurant details. |
| **Gold** | Databricks | Star schema: `fact_orders` with `dim_restaurant`, `dim_customer`, `dim_rider`, plus `restaurant_kpis` (average delivery time, late deliveries, cancellations). |
| **Orchestration** | Laptop (Airflow) | Hourly DAG: Bronze ingest + reference export → upload to Databricks → run the Databricks job → publish Gold to PostgreSQL → refresh AI knowledge and retrain the model. Falls back to running Silver/Gold locally if Databricks is not configured. |
| **Serving** | Laptop (PostgreSQL) | Gold tables are copied into a `serving` schema in one transaction, so the app never reads half-published data. |
| **FoodFlow AI** | Laptop (Ollama, FastAPI) | Help chatbot, order status and delivery-time prediction on top of the serving layer (see below). |

## FoodFlow AI

### How the LLM part works, in plain words

The chatbot does not "know" anything about FoodFlow by itself. Each answer is built in five steps:

1. **Prepare the knowledge (once per pipeline run).** Each restaurant (from the Gold tables) and each help-policy
   section becomes a short piece of text, called a *chunk*. An **embedding model** (`nomic-embed-text`) turns each
   chunk into a list of 768 numbers that captures its meaning, and the chunks and numbers are saved in PostgreSQL.
2. **Look up the order, if there is one.** If the question contains an order ID such as `O3533D72E5D`, Python
   reads that order from the Gold orders table and works out facts like "12 minutes late, credit $11.74".
3. **Find the relevant chunks (retrieval).** The question is turned into numbers the same way, and Python
   (NumPy) finds the chunks whose numbers are closest, using cosine similarity. These are the "sources" shown in the chat.
4. **Ask the LLM.** The question, the order facts and the closest chunks are sent to **Llama 3.2**, running on the
   laptop through **Ollama**, with one rule: answer only from this text, and say "I don't know" otherwise.
5. **Show the answer** in the chat page, with the order looked up and the sources used.

This pattern is called **RAG** (retrieval-augmented generation): *retrieve* the right facts first, then let the
LLM *generate* the answer from them. Step 2 is a simple form of **tool calling**: the code fetches live data for the LLM.
A step-by-step diagram is in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#3-what-happens-when-you-ask-the-chatbot-a-question).

### Features

| Feature | How it works |
|---|---|
| **Help chatbot (RAG)** | One knowledge chunk per restaurant (built from the Gold restaurant and KPI tables, plus a demo menu) and one per help-policy section. Each chunk is embedded with `nomic-embed-text` and stored in PostgreSQL (`REAL[]` column). A question is embedded, the closest chunks are found with cosine similarity in NumPy, and **Llama 3.2 (3B)** writes the answer from them only. Only changed chunks are re-embedded. |
| **Order status (simple tool calling)** | If a question contains an order ID, the order is read from the Gold fact table and given to the LLM first. Lateness and credit amounts are calculated in Python, not by the LLM, because small models are unreliable at arithmetic. |
| **Delivery-time prediction** | Ridge regression (scikit-learn) on delivered orders from Gold, using only what is known when an order is placed. 5-fold cross-validated error: about **5 minutes**, against about 6.3 for always guessing the average. Every training run is logged in `ai.model_runs`. |
| **Chat page** | A simple Flask chatbot page (`localhost:5050`) with example questions built from real order IDs. Each answer shows the order it looked up, the knowledge chunks used with their similarity scores, and the time taken. |
| **API** | FastAPI: `POST /ask`, `GET /orders/{id}`, `POST /predict`, `GET /health`, with input validation and interactive docs at `/docs`. |

Example answers (from a real run):

- *"Is the Paneer Tikka Masala vegetarian?"* → "Yes, the Paneer Tikka Masala is vegetarian. It is listed as such on the menu."
- *"My order O3533D72E5D was late, do I get a credit?"* → "Yes, you qualify for a late-delivery credit of $11.74 (20% of $58.71) since your order arrived 12 minutes after the promised 43 minutes."
- *"Do you deliver to New York?"* → "No, FoodFlow does not deliver to New York. According to the context, FoodFlow delivers only in Richmond, Virginia."

**Known limits:** a 3B model sometimes formats list answers awkwardly (for example, "which dishes are vegetarian").
A bigger free model such as `llama3.1:8b` does better if the laptop has 16 GB of memory; set `OLLAMA_CHAT_MODEL` in `.env`.
Menus and policies are made-up demo data. The simulator compresses time, so hour of day is not used as a model feature.

## Tech stack

Python · Apache Kafka · PySpark (Structured Streaming, Spark SQL) · Delta Lake · PostgreSQL ·
Apache Airflow · Databricks (Free Edition, Unity Catalog Volumes, Jobs) ·
Ollama (Llama 3.2, nomic-embed-text) · RAG · NumPy · scikit-learn · FastAPI · Flask

## Project layout

```
foodflow/
  producer.py            Simulated app -> Kafka
  seed_postgres.py       Creates and fills the PostgreSQL reference tables
  bronze.py              Kafka -> Bronze Delta (Structured Streaming)
  reference.py           PostgreSQL -> Delta (Spark JDBC)
  transforms.py          Silver and Gold logic, shared by local runs and Databricks
  local_silver_gold.py   Runs Silver and Gold on the laptop
  databricks_upload.py   Uploads new Bronze/reference files to a Databricks Volume
  databricks_run_job.py  Starts the Databricks job and waits for it
  databricks_login.py    One-time browser sign-in to Databricks
foodflow_ai/
  publish_gold.py        Gold (Databricks or local) -> PostgreSQL serving tables
  build_knowledge.py     Restaurant + policy chunks -> embeddings in PostgreSQL
  llm.py                 Ollama helpers: embeddings, similarity search, chat
  assistant.py           RAG chatbot with order-status lookup
  train_delivery_model.py  Delivery-time model (scikit-learn)
  api.py                 FastAPI service
  chat_app.py            Flask chat page
  templates/chat.html    The chat page (HTML, CSS, JavaScript)
docs/
  ARCHITECTURE.md        Detailed flowcharts and data model
knowledge/
  policies.md            Demo help policies (one chunk per section)
  menus.json             Demo menus per cuisine
databricks/
  00_setup.sql           Creates the schema and Volume (run once)
  01_silver.py           Silver notebook
  02_gold.py             Gold notebook
airflow/dags/
  foodflow_pipeline.py   The Airflow DAG
sql/
  01_reference_tables.sql
  02_serving_and_ai.sql  Serving-layer and AI tables
```

## Sample results

From the latest full Airflow run (Gold built in Databricks, then published to PostgreSQL):

- 1,152 raw events in Bronze, including the duplicates and late events the producer sends on purpose
- 341 orders in `fact_orders`: 197 delivered, 34 cancelled, 110 still in progress
- Average delivery time 36.5 minutes (18 to 55); 52 deliveries later than the restaurant's promised time
- Delivery-time model trained on the 197 delivered orders: about 5.0 minutes average error, against 6.3 for always guessing the average

## Screenshots

**Chat page (Flask):** each answer shows the order it looked up, the sources used with their similarity scores, and the time taken.

![FoodFlow chat page](docs/screenshots/01_chat_page.jpg)

**FastAPI service:** the four endpoints, and a delivery-time prediction for restaurant R001.

![FoodFlow AI API endpoints](docs/screenshots/02_api_endpoints.jpg)

![Delivery-time prediction](docs/screenshots/03_api_predict.jpg)

**Airflow DAG run:** the full run took 4 minutes 5 seconds. The branch chose Databricks, so `silver_gold_local` was skipped.
After `done`, Gold is published to PostgreSQL, then the AI knowledge is refreshed and the model retrained.

![Airflow graph: pipeline tasks](docs/screenshots/04a_airflow_graph_pipeline.jpg)

![Airflow graph: FoodFlow AI tasks](docs/screenshots/04b_airflow_graph_ai.jpg)

![Airflow run: task status and durations](docs/screenshots/05_airflow_run_tasks.jpg)

**Databricks Git folder:** the notebooks run straight from this GitHub repository (branch `main`) in Databricks Free Edition.

![Databricks Git folder linked to GitHub](docs/screenshots/06_databricks_git_folder.jpg)

**Databricks job `foodflow-silver-gold`:** three successful runs on serverless compute, silver then gold, each about 1 to 1.5 minutes.

![Databricks job runs](docs/screenshots/07_databricks_job_runs.jpg)

**Unity Catalog schema `workspace.foodflow`:** the Silver table, the five Gold tables and the `landing` Volume that receives the Bronze files.

![Databricks Catalog tables](docs/screenshots/08_databricks_catalog_tables.jpg)

## How to run it

See **[SETUP.md](SETUP.md)** for step-by-step instructions.
