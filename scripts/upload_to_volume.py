"""Upload local NSE CSVs to a Unity Catalog Volume, skipping files already there."""
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound

ROOT = Path(__file__).resolve().parents[1]
LOCAL = ROOT / "data" / "raw_nse"
VOLUME = "/Volumes/fin_lakehouse/bronze/raw_nse"   # change if your catalog name differs

w = WorkspaceClient()

for fmt in ("legacy", "udiff"):
    folder = LOCAL / fmt
    if not folder.exists():
        continue
    remote_dir = f"{VOLUME}/{fmt}"
    w.files.create_directory(remote_dir)          # safe if it already exists
    try:
        existing = {e.name for e in w.files.list_directory_contents(remote_dir)}
    except NotFound:
        existing = set()

    new_files = [f for f in sorted(folder.glob("*.csv")) if f.name not in existing]
    print(f"{fmt}: {len(new_files)} to upload, {len(existing)} already there")
    for f in new_files:
        with open(f, "rb") as fh:
            w.files.upload(f"{remote_dir}/{f.name}", fh, overwrite=False)
    print(f"{fmt}: done")