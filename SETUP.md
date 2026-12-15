# FoodFlow setup guide

Everything here is free. Part 1 runs entirely on your Mac. Part 2 adds Databricks Free Edition.
Run every command from the `FoodFlow` folder:

```bash
cd ~/Desktop/FoodFlow
```

---

## Part 1 – Run the pipeline on your Mac

### 1. One-time install (already done on this Mac)

```bash
brew install kafka postgresql@16
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
python3 -m venv .venv-airflow
.venv-airflow/bin/pip install "apache-airflow==3.4.1" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.11.txt"
cp .env.example .env
```

### 2. Start Kafka and PostgreSQL

```bash
brew services start kafka
```

```bash
brew services start postgresql@16
```

To stop them later: `brew services stop kafka` and `brew services stop postgresql@16`.

### 3. Create the database, Kafka topic and sample data (first time only)

```bash
/opt/homebrew/opt/postgresql@16/bin/createdb foodflow
```

```bash
kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic foodflow.order_events --partitions 3 --replication-factor 1
```

```bash
.venv/bin/python -m foodflow.seed_postgres
```

### 4. Send order events to Kafka

Sends 300 simulated minutes of orders (about 15 seconds). Use `--ticks 0` to run until you press Ctrl+C.

```bash
.venv/bin/python -m foodflow.producer --ticks 300 --sleep 0.05
```

### 5. Run each layer by hand

```bash
.venv/bin/python -m foodflow.bronze --available-now
```

```bash
.venv/bin/python -m foodflow.reference
```

```bash
.venv/bin/python -m foodflow.local_silver_gold
```

To watch Bronze fill up live, run `.venv/bin/python -m foodflow.bronze` (no flag) in one terminal
and the producer in another.

### 6. Run it with Airflow

```bash
export AIRFLOW_HOME="$PWD/airflow" AIRFLOW__CORE__LOAD_EXAMPLES=False
```

Run the whole DAG once from the terminal:

```bash
.venv-airflow/bin/airflow dags test foodflow_pipeline
```

Or open the Airflow web UI at http://localhost:8080. The login is printed in the terminal the first time.

```bash
.venv-airflow/bin/airflow standalone
```

---

## Part 2 – Add Databricks Free Edition

### 1. Put the project on GitHub

1. Create a free account at github.com if you don't have one.
2. Create a new **public** repository called `FoodFlow` (no README; this project already has one).
3. Push this folder to it (GitHub shows the exact commands after you create the repo).

`.env`, `data/` and the virtual environments are in `.gitignore`, so your tokens and data are never uploaded.

### 2. Sign up for Databricks Free Edition

Go to the Databricks Free Edition page and sign up. It is free and does not need a credit card.

### 3. Bring the code into Databricks

1. In Databricks, click **Workspace** → your user folder → **Create** → **Git folder**.
2. Paste your GitHub repository URL and click **Create Git folder**.
3. Open `databricks/00_setup` and click **Run all**. This creates the schema `workspace.foodflow`
   and the Volume `workspace.foodflow.landing`.

### 4. Sign in to Databricks from your Mac (browser sign-in, no token)

1. Create your `.env` file and open it:

```bash
cp .env.example .env && open -e .env
```

2. Set `DATABRICKS_HOST` to the start of the address in your browser when you're in Databricks,
   for example `https://dbc-xxxx.cloud.databricks.com`, and save. Keep `DATABRICKS_AUTH_TYPE=external-browser`.
3. Sign in. Your browser opens a Databricks page; click **Allow**. The sign-in is remembered for later runs and for Airflow.

```bash
.venv/bin/python -m foodflow.databricks_login
```

### 5. Upload Bronze and reference data

```bash
.venv/bin/python -m foodflow.databricks_upload
```

### 6. Create the Databricks job

1. Click **Jobs & Pipelines** → **Create** → **Job**. Name it `foodflow-silver-gold`.
2. First task: name `silver`, type **Notebook**, source **Workspace**, path `…/FoodFlow/databricks/01_silver`.
   Compute: **Serverless**.
3. Click **Add task** → **Notebook**: name `gold`, path `…/FoodFlow/databricks/02_gold`, **Depends on** `silver`.
4. Click **Create**, then copy the **Job ID** from the job page and add it to `.env`:

```
DATABRICKS_JOB_ID=<job id>
```

### 7. Run it

```bash
.venv/bin/python -m foodflow.databricks_run_job
```

From now on, the Airflow DAG uses Databricks automatically, because all three Databricks values are set in `.env`.

### 8. See the results

In Databricks, open **SQL Editor** and run:

```sql
SELECT restaurant_name, total_orders, avg_delivery_minutes, late_delivery_pct, cancellation_pct
FROM workspace.foodflow.gold_restaurant_kpis
ORDER BY total_orders DESC;
```

You can turn this query into a chart or a dashboard for screenshots in your README.

---

## Part 3 – FoodFlow AI (free, runs on your Mac)

### 1. Install Ollama and the two models (one time)

```bash
brew install ollama && brew services start ollama
```

```bash
ollama pull llama3.2 && ollama pull nomic-embed-text
```

### 2. Build the serving layer, knowledge base and model

The Airflow DAG does these three steps after every run. To run them by hand:

```bash
.venv/bin/python -m foodflow_ai.publish_gold
```

```bash
.venv/bin/python -m foodflow_ai.build_knowledge
```

```bash
.venv/bin/python -m foodflow_ai.train_delivery_model
```

### 3. Ask a question from the terminal

```bash
.venv/bin/python -m foodflow_ai.assistant "What happens if my order arrives late?"
```

### 4. Open the chat page

```bash
.venv/bin/python -m foodflow_ai.chat_app
```

Open http://localhost:5050, click an example question or type your own. Press Ctrl + C in the terminal to stop it.

### 5. Start the API (optional)

```bash
.venv/bin/uvicorn foodflow_ai.api:app --port 8000
```

Open http://localhost:8000/docs to try `/ask`, `/orders/{order_id}` and `/predict` in the browser.
Get a real order ID with:

```bash
psql -d foodflow -c "SELECT order_id, order_status FROM serving.fact_orders LIMIT 5"
```

## Troubleshooting

| Problem | Fix |
|---|---|
| `NoBrokersAvailable` | Kafka isn't running: `brew services start kafka` |
| `connection refused` on port 5432 | PostgreSQL isn't running: `brew services start postgresql@16` |
| `No reference data found` | Run `.venv/bin/python -m foodflow.seed_postgres` |
| Start everything again from zero | Delete `data/`, then delete and recreate the Kafka topic |
| `/ask` fails with "connection refused" | Ollama is not running: `brew services start ollama` |
| Databricks upload fails with 403 or 401 | Check `DATABRICKS_HOST` in `.env`, run `python -m foodflow.databricks_login` again, and check the Volume exists |
| `ModuleNotFoundError: foodflow` in a notebook | Make sure the notebooks are opened from the Git folder, not copied elsewhere |
