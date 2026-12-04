"""Merge each finished day of staging parts into one Parquet file, upload it to GitHub, then delete the local parts.

    publish.py                     every staging day before today (America/Chicago)
    publish.py 2026-12-04 --keep   one day, leaving the local parts in place

The local parts are deleted only after GitHub confirms the uploaded file has the same content hash.
"""
import base64
import hashlib
import re
import shutil
import sys
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import requests

ROOT = Path(__file__).resolve().parent.parent
STAGING = ROOT / "data" / "staging"
REPO = "SamEhrlich/cta-realtime-archive"
ENV = (ROOT.parent.parent / ".env").read_text()
TOKEN = re.search(r"^\s*GITHUB_PERSONAL_ACCESS_TOKEN\s*=\s*(.+)$", ENV, re.M).group(1).strip().strip("'\"")
HEADERS = {"Authorization": f"Bearer {TOKEN}", "Accept": "application/vnd.github+json"}


def publish(day: str, keep: bool) -> None:
    parts = str(STAGING / day / "part-*.parquet")
    merged = STAGING / f"{day}.parquet"
    con = duckdb.connect()
    con.execute(
        f"copy (select * from read_parquet('{parts}') order by mode, route_id, vehicle_id, fetch_ts) "
        f"to '{merged}' (format parquet, compression zstd, compression_level 19)"
    )
    n_parts = con.execute(f"select count(*) from read_parquet('{parts}')").fetchone()[0]
    n_merged = con.execute(f"select count(*) from read_parquet('{merged}')").fetchone()[0]
    assert n_parts == n_merged, f"{day}: merged {n_merged} rows from {n_parts}"

    data = merged.read_bytes()
    blob_sha = hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()
    url = f"https://api.github.com/repos/{REPO}/contents/positions/{day[:4]}/{day[5:7]}/{day}.parquet"
    body = {"message": f"positions {day} ({n_merged} rows)", "content": base64.b64encode(data).decode()}
    existing = requests.get(url, headers=HEADERS, timeout=60)
    if existing.status_code == 200:
        body["sha"] = existing.json()["sha"]
    r = requests.put(url, headers=HEADERS, json=body, timeout=600)
    r.raise_for_status()
    assert r.json()["content"]["sha"] == blob_sha, f"{day}: GitHub hash does not match the local file"
    print(f"{day}: {n_merged} rows, {len(data) / 1e6:.1f} MB uploaded", flush=True)
    merged.unlink()
    if not keep:
        shutil.rmtree(STAGING / day)


if __name__ == "__main__":
    args = [a for a in sys.argv[1:] if a != "--keep"]
    today = datetime.now(ZoneInfo("America/Chicago")).strftime("%Y-%m-%d")
    days = args or sorted(p.name for p in STAGING.iterdir() if p.is_dir() and p.name < today)
    for d in days:
        publish(d, keep="--keep" in sys.argv)
