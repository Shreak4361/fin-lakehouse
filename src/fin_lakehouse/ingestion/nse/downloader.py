import hashlib
import io
import logging
import random
import time
import zipfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import requests

from .manifest import Manifest
from .urls import build_url, get_format

log = logging.getLogger(__name__)

HEADERS = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"),
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
    "Referer": "https://www.nseindia.com/",
}


class NseDownloader:
    def __init__(self, out_dir, manifest_path, min_delay=1.0, max_delay=2.0,
                 max_retries=3, recheck_days=3):
        self.out_dir = Path(out_dir)
        self.manifest = Manifest(manifest_path)
        self.min_delay, self.max_delay = min_delay, max_delay
        self.max_retries = max_retries
        self.recheck_days = recheck_days   # recent "no file" days get retried
        self.session = self._new_session()

    def _new_session(self):
        s = requests.Session()
        s.headers.update(HEADERS)
        try:
            s.get("https://www.nseindia.com", timeout=20)  # collect cookies
        except requests.RequestException as e:
            log.warning("Warm-up request failed: %s", e)
        return s

    def _should_skip(self, d: date) -> bool:
        row = self.manifest.get(d.isoformat())
        if not row:
            return False
        if row["status"] == "ok":
            return True
        if row["status"] == "no_file":
            return (date.today() - d).days > self.recheck_days
        return False  # 'error' / 'bad_zip' get retried

    def _fetch(self, url):
        """Returns (response or None). Retries on blocks and server errors."""
        for attempt in range(1, self.max_retries + 1):
            try:
                resp = self.session.get(url, timeout=30)
                if resp.status_code in (200, 404):
                    return resp
                log.warning("HTTP %s for %s (attempt %d)", resp.status_code, url, attempt)
                if resp.status_code in (401, 403):
                    self.session = self._new_session()  # refresh cookies
            except requests.RequestException as e:
                log.warning("Network error %s (attempt %d)", e, attempt)
            time.sleep(2 ** attempt)  # backoff: 2s, 4s, 8s
        return None

    def download_day(self, d: date) -> str:
        fmt, url = get_format(d), build_url(d)
        row = {"trade_date": d.isoformat(), "format": fmt, "url": url, "status": "",
               "http_code": "", "size_bytes": "", "sha256": "",
               "attempted_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}

        resp = self._fetch(url)
        if resp is None:
            row["status"] = "error"
        elif resp.status_code == 404:
            row.update(status="no_file", http_code=404)   # holiday or not published
        else:
            row["http_code"] = 200
            try:
                with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
                    csvs = [n for n in zf.namelist() if n.lower().endswith(".csv")]
                    data = zf.read(csvs[0])
                target = self.out_dir / fmt / f"{d:%Y%m%d}.csv"
                target.parent.mkdir(parents=True, exist_ok=True)
                tmp = target.with_suffix(".part")
                tmp.write_bytes(data)
                tmp.replace(target)
                row.update(status="ok", size_bytes=len(data),
                           sha256=hashlib.sha256(data).hexdigest())
            except (zipfile.BadZipFile, IndexError):
                row["status"] = "bad_zip"

        self.manifest.upsert(row)
        return row["status"]

    def run(self, start: date, end: date):
        counts = {}
        d = start
        while d <= end:
            if d.weekday() < 5 and not self._should_skip(d):   # Mon-Fri only
                status = self.download_day(d)
                counts[status] = counts.get(status, 0) + 1
                log.info("%s -> %s", d, status)
                time.sleep(random.uniform(self.min_delay, self.max_delay))
            d += timedelta(days=1)
        log.info("Summary: %s", counts or "nothing to do")
        return counts