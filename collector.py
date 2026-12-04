"""Record CTA vehicle positions (bus + rail) every 30 s into 10-minute Parquet parts under data/staging/DATE/.

A row is written when a vehicle's reported timestamp or position changes, so a bus that has not reported
since the last poll is not repeated. DATE is the America/Chicago calendar day of the poll.
"""
import re
import signal
import sys
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from google.transit import gtfs_realtime_pb2

ROOT = Path(__file__).resolve().parent.parent
STAGING = ROOT / "data" / "staging"
FEED = "https://transitdata.transitchicago.com/GtfsRealtime/VehiclePositions.pb"
POLL_SECONDS = 30
PART_SECONDS = 600
CHICAGO = ZoneInfo("America/Chicago")
RAIL = {"Red", "Blue", "Brn", "G", "Org", "P", "Pink", "Y"}
SCHEMA = pa.schema([
    ("fetch_ts", pa.int64()),      # poll time, epoch seconds
    ("feed_ts", pa.int64()),       # feed header timestamp
    ("mode", pa.string()),         # bus | rail
    ("route_id", pa.string()),
    ("vehicle_id", pa.string()),   # bus fleet number, or rail run number
    ("label", pa.string()),
    ("trip_id", pa.string()),      # matches trips.txt in CTA's GTFS schedule
    ("start_date", pa.string()),
    ("start_time", pa.string()),
    ("direction_id", pa.int8()),
    ("lat", pa.float64()),
    ("lon", pa.float64()),
    ("bearing", pa.float32()),
    ("vehicle_ts", pa.int64()),    # when the vehicle reported this position
    ("stop_id", pa.string()),
])

ENV = (ROOT.parent.parent / ".env").read_text()
KEY = re.search(r"^\s*CTA_REALTIME_KEY\s*=\s*(.+)$", ENV, re.M).group(1).strip().strip("'\"")

rows = {name: [] for name in SCHEMA.names}
last = {}  # (mode, vehicle_id) -> (vehicle_ts, lat, lon)


def record(body: bytes, fetch_ts: int) -> None:
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(body)
    for e in feed.entity:
        v = e.vehicle
        mode = "rail" if v.trip.route_id in RAIL else "bus"
        lat, lon = round(v.position.latitude, 6), round(v.position.longitude, 6)
        seen = (v.timestamp, lat, lon)
        if last.get((mode, v.vehicle.id)) == seen:
            continue
        last[(mode, v.vehicle.id)] = seen
        for name, value in (
            ("fetch_ts", fetch_ts), ("feed_ts", feed.header.timestamp), ("mode", mode),
            ("route_id", v.trip.route_id), ("vehicle_id", v.vehicle.id), ("label", v.vehicle.label or None),
            ("trip_id", v.trip.trip_id or None), ("start_date", v.trip.start_date or None),
            ("start_time", v.trip.start_time or None),
            ("direction_id", v.trip.direction_id if v.trip.HasField("direction_id") else None),
            ("lat", lat), ("lon", lon),
            ("bearing", v.position.bearing if v.position.HasField("bearing") else None),
            ("vehicle_ts", v.timestamp or None), ("stop_id", v.stop_id or None),
        ):
            rows[name].append(value)


def flush(part_start: int) -> None:
    if not rows["fetch_ts"]:
        return
    t = datetime.fromtimestamp(part_start, CHICAGO)
    path = STAGING / t.strftime("%Y-%m-%d") / f"part-{t.strftime('%H%M%S')}-{int(time.time())}.parquet"  # write time keeps a restart from overwriting
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    pq.write_table(pa.table(rows, schema=SCHEMA), tmp, compression="zstd")
    tmp.rename(path)
    for col in rows.values():
        col.clear()


def main() -> None:
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    part = int(time.time()) // PART_SECONDS * PART_SECONDS
    try:
        while True:
            slot = (int(time.time()) // POLL_SECONDS + 1) * POLL_SECONDS
            time.sleep(slot - time.time())
            if slot // PART_SECONDS * PART_SECONDS != part:
                flush(part)
                part = slot // PART_SECONDS * PART_SECONDS
            try:
                r = requests.get(FEED, params={"key": KEY}, timeout=20)
                r.raise_for_status()
                record(r.content, slot)
            except Exception as ex:  # a missed poll is a gap in the data, not a reason to stop
                print(f"poll {slot} failed: {type(ex).__name__}", flush=True)
    finally:
        flush(part)


if __name__ == "__main__":
    main()
