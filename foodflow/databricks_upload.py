"""Uploads the Bronze and reference Delta tables from your Mac to a Databricks Volume.

Only new files are sent, so repeated runs are fast. Delta data files never change once written,
so a file that already exists in the Volume is skipped.

Run:  python -m foodflow.databricks_upload
Needs DATABRICKS_HOST in .env and a one-time  python -m foodflow.databricks_login  (see SETUP.md).
"""
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound

from foodflow import config

# Local Delta tables to upload, as (local folder, folder inside the Volume)
TABLES = [
    (config.BRONZE_PATH, "bronze/order_events"),
    (config.REFERENCE_DIR / "restaurants", "reference/restaurants"),
    (config.REFERENCE_DIR / "customers", "reference/customers"),
]
# This Delta file is rewritten in place, so it is always uploaded again
ALWAYS_UPLOAD = {"_last_checkpoint"}


def remote_files(w: WorkspaceClient, folder: str) -> set:
    try:
        return {Path(e.path).name for e in w.files.list_directory_contents(folder) if not e.is_directory}
    except NotFound:
        return set()


def upload_table(w: WorkspaceClient, local_dir: Path, volume_dir: str) -> int:
    if not local_dir.exists():
        print(f"Skipping {local_dir}: not found. Run the earlier steps first.")
        return 0
    uploaded = 0
    for folder in sorted({p.parent for p in local_dir.rglob("*") if p.is_file()}):
        remote_folder = f"{volume_dir}/{folder.relative_to(local_dir).as_posix()}".rstrip("/.")
        existing = remote_files(w, remote_folder)
        for file in sorted(folder.iterdir()):
            if not file.is_file() or file.name.endswith(".crc"):
                continue
            if file.name in existing and file.name not in ALWAYS_UPLOAD:
                continue
            with file.open("rb") as fh:
                w.files.upload(f"{remote_folder}/{file.name}", fh, overwrite=True)
            uploaded += 1
    return uploaded


def main():
    w = WorkspaceClient()  # uses DATABRICKS_HOST and DATABRICKS_AUTH_TYPE from .env
    total = 0
    for local_dir, sub in TABLES:
        n = upload_table(w, local_dir, f"{config.DATABRICKS_VOLUME}/{sub}")
        print(f"Uploaded {n} new files: {local_dir.relative_to(config.ROOT)} -> {config.DATABRICKS_VOLUME}/{sub}")
        total += n
    print(f"Done: {total} files uploaded.")


if __name__ == "__main__":
    main()
