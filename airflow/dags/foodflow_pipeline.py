"""FoodFlow pipeline, orchestrated by Airflow on your Mac.

1. bronze_ingest     Spark Structured Streaming reads the new Kafka events into the Bronze Delta table
2. export_reference  Spark JDBC copies restaurants and customers from PostgreSQL to Delta
3. choose_target     Uses Databricks if DATABRICKS_HOST and DATABRICKS_JOB_ID are set in .env,
                     otherwise runs Silver and Gold locally
4a. upload_to_databricks -> run_databricks_job   (Silver and Gold in Databricks Free Edition)
4b. silver_gold_local                            (same Silver and Gold code on your Mac)

The Kafka producer runs on its own (python -m foodflow.producer) and is not part of this DAG.
"""
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, task

PROJECT = Path(__file__).resolve().parents[2]
RUN = f"cd '{PROJECT}' && .venv/bin/python -m"


def databricks_configured() -> bool:
    env_file = PROJECT / ".env"
    if not env_file.exists():
        return False
    values = {}
    for line in env_file.read_text().splitlines():
        if "=" in line and not line.strip().startswith("#"):
            key, _, value = line.partition("=")
            values[key.strip()] = value.strip()
    return all(values.get(k) for k in ("DATABRICKS_HOST", "DATABRICKS_JOB_ID"))


with DAG(
    dag_id="foodflow_pipeline",
    description="Kafka -> Bronze (local Spark) -> Silver/Gold (Databricks or local)",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["foodflow"],
) as dag:

    bronze_ingest = BashOperator(
        task_id="bronze_ingest",
        bash_command=f"{RUN} foodflow.bronze --available-now",
    )

    export_reference = BashOperator(
        task_id="export_reference",
        bash_command=f"{RUN} foodflow.reference",
    )

    @task.branch(task_id="choose_target")
    def choose_target():
        return "upload_to_databricks" if databricks_configured() else "silver_gold_local"

    upload_to_databricks = BashOperator(
        task_id="upload_to_databricks",
        bash_command=f"{RUN} foodflow.databricks_upload",
    )

    run_databricks_job = BashOperator(
        task_id="run_databricks_job",
        bash_command=f"{RUN} foodflow.databricks_run_job",
        execution_timeout=timedelta(minutes=30),
    )

    silver_gold_local = BashOperator(
        task_id="silver_gold_local",
        bash_command=f"{RUN} foodflow.local_silver_gold",
    )

    done = EmptyOperator(task_id="done", trigger_rule="none_failed_min_one_success")

    target = choose_target()
    [bronze_ingest, export_reference] >> target
    target >> upload_to_databricks >> run_databricks_job >> done
    target >> silver_gold_local >> done
