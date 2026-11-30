"""A CSV logbook of every download attempt, so reruns can skip finished work."""
import csv
import os
from pathlib import Path

FIELDS = ["trade_date", "format", "url", "status", "http_code",
          "size_bytes", "sha256", "attempted_at"]


class Manifest:
    def __init__(self, path):
        self.path = Path(path)
        self.rows = {}
        if self.path.exists():
            with open(self.path, newline="", encoding="utf-8") as f:
                for row in csv.DictReader(f):
                    self.rows[row["trade_date"]] = row

    def get(self, trade_date: str):
        return self.rows.get(trade_date)

    def upsert(self, row: dict):
        self.rows[row["trade_date"]] = row
        self._flush()

    def _flush(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        with open(tmp, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=FIELDS)
            writer.writeheader()
            for key in sorted(self.rows):
                writer.writerow(self.rows[key])
        os.replace(tmp, self.path)  # safe swap: never leaves a half-written file