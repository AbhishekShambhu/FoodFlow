"""Publishes the Gold tables to PostgreSQL (the serving layer FoodFlow AI reads from).

Gold is read from wherever the pipeline built it:
  - Databricks (when DATABRICKS_HOST and DATABRICKS_JOB_ID are set): through the SQL warehouse
  - otherwise the local Delta tables in data/lake/gold

Run:  python -m foodflow_ai.publish_gold  [--source local|databricks]
"""
import argparse
import time
from datetime import date, datetime
from decimal import Decimal

from foodflow import config
from foodflow.seed_postgres import connect

TABLES = {
    # serving table -> (local Gold folder, Databricks table)
    "fact_orders": ("fact_orders", "gold_fact_orders"),
    "dim_restaurant": ("dim_restaurant", "gold_dim_restaurant"),
    "restaurant_kpis": ("restaurant_kpis", "gold_restaurant_kpis"),
}
DATABRICKS_SCHEMA = "workspace.foodflow"


def read_local(folder: str) -> list[dict]:
    from foodflow.spark_session import get_spark

    spark = get_spark("foodflow-publish-gold")
    return [row.asDict() for row in spark.read.format("delta").load(str(config.GOLD_DIR / folder)).collect()]


def _convert(value, type_name: str):
    """The SQL warehouse returns every value as text; turn it back into a Python value."""
    if value is None:
        return None
    if type_name in ("INT", "LONG", "SHORT", "BYTE"):
        return int(value)
    if type_name in ("DOUBLE", "FLOAT", "DECIMAL"):
        return Decimal(value)
    if type_name == "BOOLEAN":
        return value.lower() == "true"
    if type_name == "TIMESTAMP":
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    if type_name == "DATE":
        return date.fromisoformat(value)
    return value


def read_databricks(table: str) -> list[dict]:
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import StatementState

    w = WorkspaceClient()
    warehouse = next(iter(w.warehouses.list()))
    resp = w.statement_execution.execute_statement(
        warehouse_id=warehouse.id, statement=f"SELECT * FROM {DATABRICKS_SCHEMA}.{table}", wait_timeout="50s"
    )
    while resp.status.state in (StatementState.PENDING, StatementState.RUNNING):  # warehouse still starting
        time.sleep(5)
        resp = w.statement_execution.get_statement(resp.statement_id)
    if resp.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"Reading {table} failed: {resp.status.error.message if resp.status.error else resp.status.state}")
    columns = [(c.name, c.type_name.value) for c in resp.manifest.schema.columns]
    rows, chunk = [], resp.result
    while chunk is not None:
        rows += [{name: _convert(v, t) for (name, t), v in zip(columns, r)} for r in chunk.data_array or []]
        nxt = chunk.next_chunk_index
        chunk = w.statement_execution.get_statement_result_chunk_n(resp.statement_id, nxt) if nxt else None
    return rows


def write_table(cur, table: str, rows: list[dict]):
    cur.execute(f"SELECT column_name FROM information_schema.columns "
                f"WHERE table_schema = 'serving' AND table_name = %s ORDER BY ordinal_position", (table,))
    columns = [r[0] for r in cur.fetchall()]
    cur.execute(f"TRUNCATE serving.{table}")
    with cur.copy(f"COPY serving.{table} ({', '.join(columns)}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row([row.get(c) for c in columns])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=["local", "databricks"],
                        default="databricks" if config.databricks_configured() else "local")
    args = parser.parse_args()

    data = {}
    for serving_table, (local_folder, databricks_table) in TABLES.items():
        data[serving_table] = read_databricks(databricks_table) if args.source == "databricks" else read_local(local_folder)

    ddl = (config.ROOT / "sql" / "02_serving_and_ai.sql").read_text()
    with connect() as conn, conn.cursor() as cur:
        cur.execute(ddl)
        for table, rows in data.items():  # one transaction: the app never sees half-published data
            write_table(cur, table, rows)
            print(f"Published {len(rows)} rows: Gold ({args.source}) -> serving.{table}")
        cur.execute("INSERT INTO serving.publish_log (source, orders) VALUES (%s, %s)",
                    (args.source, len(data["fact_orders"])))


if __name__ == "__main__":
    main()
