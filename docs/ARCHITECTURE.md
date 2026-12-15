# FoodFlow architecture

Four diagrams, from the big picture down to the details:

1. [End-to-end flow](#1-end-to-end-flow): every component, from the simulated app to the chat page
2. [Airflow DAG](#2-airflow-dag): the tasks that run every hour, and in what order
3. [Chatbot request](#3-what-happens-when-you-ask-the-chatbot-a-question): what happens when you ask a question
4. [Data model](#4-data-model): the Gold star schema and the AI tables

Everything is free: Kafka, Spark, PostgreSQL, Airflow, Ollama and Flask run on a laptop,
and the Silver and Gold layers run in Databricks Free Edition.

---

## 1. End-to-end flow

```mermaid
flowchart TB
    %% ---------- SOURCE ----------
    subgraph SRC["1 · SOURCE  (laptop, Python)"]
        direction TB
        PROD["<b>producer.py</b><br/>Simulated food delivery app<br/>1 tick = 1 simulated minute<br/>placed → accepted → picked_up → delivered<br/>8% cancelled · 3% duplicates · 5% late events<br/>adds sent_at to every event"]
        PGSRC[("<b>PostgreSQL 16 · foodflow DB</b><br/>restaurants (20)<br/>customers (200)<br/>seeded by seed_postgres.py")]
    end

    %% ---------- STREAMING ----------
    subgraph STREAM["2 · STREAMING  (laptop)"]
        KAFKA[["<b>Apache Kafka 4.1 · KRaft</b><br/>topic: foodflow.order_events<br/>3 partitions · key = order_id<br/>JSON value"]]
    end

    %% ---------- LOCAL LAKE ----------
    subgraph LAKE["3 · LOCAL LAKE  (laptop, PySpark 3.5 + Delta Lake)"]
        direction TB
        BRONZE[("<b>Bronze · order_events</b><br/>Structured Streaming, trigger availableNow<br/>raw JSON kept unchanged<br/>+ topic, partition, offset, kafka_timestamp, ingested_at<br/>checkpoint: _checkpoints/bronze")]
        REF[("<b>Reference · restaurants, customers</b><br/>Spark JDBC copy from PostgreSQL<br/>+ exported_at")]
    end

    %% ---------- DATABRICKS ----------
    subgraph DBX["4 · DATABRICKS FREE EDITION  (serverless)"]
        direction TB
        VOL[/"<b>Unity Catalog Volume</b><br/>/Volumes/workspace/foodflow/landing<br/>bronze/ · reference/<br/>only new files uploaded (SDK Files API)"/]
        subgraph JOB["Job: foodflow-silver-gold  (notebooks from GitHub Git folder)"]
            direction TB
            SILVER[("<b>Silver · silver_order_events</b><br/>parse JSON with a fixed schema<br/>watermark 2 h + dropDuplicatesWithinWatermark(event_id)<br/>validate required fields and event types<br/>mask PII: phone → ***-***-1234, email → SHA-256<br/>is_late_arrival: sent_at − event_time > 5 min<br/>join restaurant details")]
            GOLD[("<b>Gold · star schema</b><br/>gold_fact_orders: one row per order, step times,<br/>status, delivery_minutes, is_late_delivery<br/>gold_dim_restaurant · gold_dim_customer (masked)<br/>gold_dim_rider · gold_restaurant_kpis")]
        end
    end

    LOCALSG["<b>Fallback: local_silver_gold.py</b><br/>same transforms.py code on the laptop<br/>when Databricks is not configured"]

    %% ---------- SERVING ----------
    subgraph SERVE["5 · SERVING LAYER  (laptop, PostgreSQL schema 'serving')"]
        SERVING[("<b>serving.fact_orders</b><br/><b>serving.dim_restaurant</b><br/><b>serving.restaurant_kpis</b><br/>published in one transaction<br/>publish_log: when, from where, how many")]
    end

    %% ---------- AI ----------
    subgraph AI["6 · FOODFLOW AI  (laptop, all free)"]
        direction TB
        DOCS["<b>knowledge/</b><br/>policies.md: 8 help sections<br/>menus.json: dishes per cuisine,<br/>price, vegetarian, spice, allergens"]
        KB[("<b>ai.knowledge_chunks</b><br/>28 chunks: 20 restaurants + 8 policies<br/>restaurant chunk = Gold details + KPIs + menu<br/>embedding REAL[768] · content_hash<br/>only changed chunks re-embedded")]
        EMB["<b>Ollama · nomic-embed-text</b><br/>768-dimension embeddings"]
        LLM["<b>Ollama · Llama 3.2 (3B)</b><br/>runs on the laptop<br/>temperature 0.1"]
        ML["<b>Delivery-time model</b><br/>scikit-learn Ridge regression<br/>features: prep time, promise, cuisine,<br/>items, amount · 5-fold CV error ≈ 5 min<br/>models/delivery_time.joblib<br/>runs logged in ai.model_runs"]
        ASSIST["<b>assistant.py</b><br/>1. order ID in question? → read the order (tool)<br/>2. embed question → cosine similarity (NumPy)<br/>3. top chunks + order facts → LLM → answer<br/>lateness and credit maths done in Python"]
    end

    %% ---------- APPS ----------
    subgraph APPS["7 · APPS  (laptop)"]
        direction LR
        FLASK["<b>Flask chat page</b><br/>localhost:5050<br/>chat bubbles, example questions,<br/>shows looked-up orders and sources"]
        FASTAPI["<b>FastAPI service</b><br/>localhost:8000<br/>POST /ask · GET /orders/{id}<br/>POST /predict · GET /health · /docs"]
    end
    USER(["👤 Customer / tester"])

    %% ---------- ORCHESTRATION ----------
    AIRFLOW{{"<b>Apache Airflow 3 · DAG foodflow_pipeline</b><br/>hourly · retries 2 · one run at a time<br/>bronze_ingest · export_reference · upload · run job<br/>publish Gold · refresh knowledge · retrain model"}}

    %% ---------- DATA FLOW ----------
    PROD -- "JSON events<br/>kafka-python" --> KAFKA
    PROD -. "reads restaurants<br/>for prep times" .-> PGSRC
    KAFKA -- "readStream<br/>startingOffsets earliest" --> BRONZE
    PGSRC -- "Spark JDBC" --> REF
    BRONZE -- "upload new files" --> VOL
    REF -- "upload new files" --> VOL
    VOL --> SILVER --> GOLD
    BRONZE -. "if no Databricks" .-> LOCALSG
    REF -.-> LOCALSG
    GOLD -- "SQL warehouse<br/>statement API" --> SERVING
    LOCALSG -. "local Gold Delta" .-> SERVING
    SERVING -- "restaurants + KPIs" --> KB
    DOCS --> KB
    KB <-- "embed" --> EMB
    SERVING -- "delivered orders" --> ML
    KB --> ASSIST
    SERVING -- "order lookup" --> ASSIST
    ASSIST <--> LLM
    ASSIST --> FLASK
    ASSIST --> FASTAPI
    ML --> FASTAPI
    USER --> FLASK
    USER --> FASTAPI

    %% ---------- ORCHESTRATION (task details in diagram 2) ----------
    AIRFLOW -. "runs layers 3 to 6 every hour<br/>(tasks in diagram 2)" .-> LAKE

    classDef src fill:#fff4e6,stroke:#d9822b,color:#222
    classDef stream fill:#fde8e8,stroke:#c0392b,color:#222
    classDef lake fill:#f3ece0,stroke:#8d6e63,color:#222
    classDef dbx fill:#ffe9e0,stroke:#ff3621,color:#222
    classDef serve fill:#e8f1fb,stroke:#2f6fb2,color:#222
    classDef ai fill:#efe8fb,stroke:#6c4bc2,color:#222
    classDef app fill:#e6f6ec,stroke:#2f7d4f,color:#222
    classDef orch fill:#e0f4f7,stroke:#017cee,color:#222
    class PROD,PGSRC src
    class KAFKA stream
    class BRONZE,REF,LOCALSG lake
    class VOL,SILVER,GOLD dbx
    class SERVING serve
    class DOCS,KB,EMB,LLM,ML,ASSIST ai
    class FLASK,FASTAPI,USER app
    class AIRFLOW orch
```

| # | Layer | Runs on | Tools | Main files |
|---|---|---|---|---|
| 1 | Source | Laptop | Python, Faker, PostgreSQL | `foodflow/producer.py`, `foodflow/seed_postgres.py`, `sql/01_reference_tables.sql` |
| 2 | Streaming | Laptop | Kafka 4.1 (KRaft) | topic `foodflow.order_events` |
| 3 | Bronze + reference | Laptop | PySpark Structured Streaming, Spark JDBC, Delta Lake | `foodflow/bronze.py`, `foodflow/reference.py` |
| 4 | Silver + Gold | Databricks Free Edition | Unity Catalog Volume, serverless job, notebooks from a Git folder | `databricks/01_silver.py`, `databricks/02_gold.py`, `foodflow/transforms.py` |
| 5 | Serving | Laptop | PostgreSQL | `foodflow_ai/publish_gold.py`, `sql/02_serving_and_ai.sql` |
| 6 | AI | Laptop | Ollama (Llama 3.2, nomic-embed-text), NumPy, scikit-learn | `foodflow_ai/build_knowledge.py`, `assistant.py`, `train_delivery_model.py` |
| 7 | Apps | Laptop | Flask, FastAPI | `foodflow_ai/chat_app.py`, `foodflow_ai/api.py` |
| – | Orchestration | Laptop | Airflow 3 | `airflow/dags/foodflow_pipeline.py` |

---

## 2. Airflow DAG

One run of `foodflow_pipeline` (hourly). The branch picks Databricks when `DATABRICKS_HOST` and
`DATABRICKS_JOB_ID` are set in `.env`; otherwise Silver and Gold run on the laptop.

```mermaid
flowchart LR
    B["<b>bronze_ingest</b><br/>Kafka → Bronze Delta<br/>availableNow"]
    R["<b>export_reference</b><br/>PostgreSQL → Delta<br/>Spark JDBC"]
    C{"<b>choose_target</b><br/>Databricks<br/>configured?"}
    U["<b>upload_to_databricks</b><br/>new Delta files →<br/>UC Volume"]
    J["<b>run_databricks_job</b><br/>Silver → Gold<br/>serverless, waits for result"]
    L["<b>silver_gold_local</b><br/>Silver → Gold<br/>on the laptop"]
    D(["<b>done</b><br/>none_failed_min_one_success"])
    P["<b>publish_gold_to_postgres</b><br/>Gold → serving schema<br/>one transaction"]
    K["<b>refresh_ai_knowledge</b><br/>re-embed changed chunks<br/>Ollama"]
    M["<b>retrain_delivery_model</b><br/>Ridge regression<br/>log to ai.model_runs"]

    B --> C
    R --> C
    C -- "yes" --> U --> J --> D
    C -- "no" --> L --> D
    D --> P
    P --> K
    P --> M

    classDef pipe fill:#e0f4f7,stroke:#017cee,color:#222
    classDef dbx fill:#ffe9e0,stroke:#ff3621,color:#222
    classDef ai fill:#efe8fb,stroke:#6c4bc2,color:#222
    class B,R,C,L,D pipe
    class U,J dbx
    class P,K,M ai
```

Example run (Dec 15, 2026): 141 new events → Bronze 1,152 rows → 8 new files uploaded → Databricks job
SUCCESS → 341 orders published → model retrained on 197 deliveries → 19 changed chunks re-embedded.

---

## 3. What happens when you ask the chatbot a question

```mermaid
sequenceDiagram
    autonumber
    actor U as Customer
    participant UI as Flask chat page<br/>(browser)
    participant A as assistant.py
    participant PG as PostgreSQL<br/>serving + ai schemas
    participant E as Ollama<br/>nomic-embed-text
    participant L as Ollama<br/>Llama 3.2

    U->>UI: "My order O3533D72E5D was late, do I get a credit?"
    UI->>A: POST /chat {message}
    A->>A: regex finds order ID O + 10 characters
    A->>PG: SELECT order + restaurant<br/>FROM serving.fact_orders (Gold)
    PG-->>A: delivered 12 min after the 43-min promise, $58.71
    A->>A: Python works out lateness and credit<br/>(12 > 10 min → 20% = $11.74)
    A->>E: embed question ("search_query: …")
    E-->>A: 768-number vector
    A->>PG: load ai.knowledge_chunks embeddings
    A->>A: cosine similarity (NumPy) → top 2 chunks<br/>(policy:late-deliveries, policy:refunds)
    A->>L: system rules + ORDER LOOKUP RESULT + HELP ARTICLES + question
    L-->>A: "Yes, you qualify for a late-delivery credit of $11.74…"
    A-->>UI: answer + looked-up orders + sources with scores
    UI-->>U: chat bubble with tags: order, sources, seconds taken
```

Why it is built this way:

- **Order facts come first** in the prompt, and the number of help articles drops from 4 to 2, so the model does not lose the order among unrelated text.
- **Arithmetic is done in Python**: a 3B model got "48 vs 45 minutes" and "20% of $58.71" wrong in testing.
- **Answers only from context**: the system prompt tells the model to say it doesn't know instead of guessing.

---

## 4. Data model

```mermaid
erDiagram
    GOLD_FACT_ORDERS }o--|| GOLD_DIM_RESTAURANT : "restaurant_id"
    GOLD_FACT_ORDERS }o--|| GOLD_DIM_CUSTOMER : "customer_id"
    GOLD_FACT_ORDERS }o--o| GOLD_DIM_RIDER : "rider_id"
    GOLD_RESTAURANT_KPIS ||--|| GOLD_DIM_RESTAURANT : "restaurant_id"
    AI_KNOWLEDGE_CHUNKS }o--o| GOLD_DIM_RESTAURANT : "menu:R001 ... built from"

    GOLD_FACT_ORDERS {
        string order_id PK
        string customer_id FK
        string restaurant_id FK
        string rider_id FK
        decimal order_amount
        int items_count
        int promised_delivery_minutes
        timestamp placed_at
        timestamp accepted_at
        timestamp picked_up_at
        timestamp delivered_at
        timestamp cancelled_at
        string order_status "delivered, cancelled, in_progress"
        decimal prep_minutes
        decimal delivery_minutes
        boolean is_late_delivery
    }
    GOLD_DIM_RESTAURANT {
        string restaurant_id PK
        string restaurant_name
        string cuisine
        string city
        string zip_code
        int avg_prep_minutes
        int promised_delivery_minutes
    }
    GOLD_DIM_CUSTOMER {
        string customer_id PK
        string customer_email_hash "SHA-256"
        string customer_phone_masked "***-***-1234"
        string zip_code
        date signup_date
    }
    GOLD_DIM_RIDER {
        string rider_id PK
        timestamp first_seen_at
        int orders_handled
    }
    GOLD_RESTAURANT_KPIS {
        string restaurant_id PK
        int total_orders
        decimal avg_delivery_minutes
        decimal late_delivery_pct
        decimal cancellation_pct
        decimal total_revenue
    }
    AI_KNOWLEDGE_CHUNKS {
        string chunk_id PK "menu:R001 or policy:refunds"
        string source "menu or policy"
        string title
        string content
        string content_hash "skip re-embedding if unchanged"
        float embedding "REAL[768]"
    }
```

In PostgreSQL, the Gold tables are copied into the `serving` schema (`serving.fact_orders`, `serving.dim_restaurant`,
`serving.restaurant_kpis`); `ai.knowledge_chunks` and `ai.model_runs` hold the AI data.
