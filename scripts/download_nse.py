import argparse
import logging
from datetime import date
from pathlib import Path

from fin_lakehouse.ingestion.nse.downloader import NseDownloader

ROOT = Path(__file__).resolve().parents[1]

parser = argparse.ArgumentParser()
parser.add_argument("--start", type=date.fromisoformat, default=date(2024, 1, 1))
parser.add_argument("--end", type=date.fromisoformat, default=date.today())
args = parser.parse_args()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

NseDownloader(
    out_dir=ROOT / "data" / "raw_nse",
    manifest_path=ROOT / "data" / "manifest.csv",
).run(args.start, args.end)