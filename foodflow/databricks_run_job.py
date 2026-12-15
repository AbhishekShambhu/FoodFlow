"""Starts the FoodFlow Silver and Gold job in Databricks and waits for it to finish.

Run:  python -m foodflow.databricks_run_job
Needs DATABRICKS_HOST and DATABRICKS_JOB_ID in .env and a one-time  python -m foodflow.databricks_login.
"""
import sys

from databricks.sdk import WorkspaceClient

from foodflow import config


def main():
    if not config.DATABRICKS_JOB_ID:
        sys.exit("DATABRICKS_JOB_ID is not set in .env. Create the job first (see SETUP.md).")
    w = WorkspaceClient()
    print(f"Starting Databricks job {config.DATABRICKS_JOB_ID}...")
    run = w.jobs.run_now(job_id=int(config.DATABRICKS_JOB_ID)).result()  # waits until the run ends
    state = run.state.result_state.value if run.state and run.state.result_state else "UNKNOWN"
    print(f"Databricks run finished with state: {state}. Details: {run.run_page_url}")
    if state != "SUCCESS":
        sys.exit(1)


if __name__ == "__main__":
    main()
