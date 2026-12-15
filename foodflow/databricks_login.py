"""Signs in to Databricks in your browser (OAuth), so no access token has to be copied anywhere.

Run once:  python -m foodflow.databricks_login
Needs DATABRICKS_HOST in .env. The sign-in is remembered, so later runs (and Airflow) reuse it.
"""
import os
import sys

from databricks.sdk import WorkspaceClient

from foodflow import config  # noqa: F401  (loads .env)


def main():
    host = os.getenv("DATABRICKS_HOST")
    if not host:
        sys.exit("Set DATABRICKS_HOST in .env first, e.g. https://dbc-xxxx.cloud.databricks.com")
    print(f"Opening your browser to sign in to {host} ...")
    w = WorkspaceClient(host=host, auth_type="external-browser")
    me = w.current_user.me()
    print(f"Signed in to Databricks as {me.user_name}.")


if __name__ == "__main__":
    main()
