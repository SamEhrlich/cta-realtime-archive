# cta-realtime-archive

Daily Parquet files of Chicago Transit Authority vehicle positions, bus and rail, sampled every 30 seconds
from CTA's GTFS-realtime VehiclePositions feed. Collection started 2026-12-04.

## Layout

```
positions/YYYY/MM/YYYY-MM-DD.parquet   one file per America/Chicago calendar day
collector.py                           polls the feed and writes 10-minute parts
publish.py                             merges a finished day and uploads it here
```

Each file is sorted by `mode, route_id, vehicle_id, fetch_ts` and compressed with zstd.

| Column | Type | Meaning |
| --- | --- | --- |
| `fetch_ts` | int64 | Poll time, epoch seconds (30-second slots) |
| `feed_ts` | int64 | Feed header timestamp |
| `mode` | string | `bus` or `rail` |
| `route_id` | string | Bus route (`66`, `J14`) or rail line (`Red`, `Blue`, `Brn`, `G`, `Org`, `P`, `Pink`, `Y`) |
| `vehicle_id` | string | Bus fleet number, or rail run number (CTA does not publish rail car numbers) |
| `label` | string | Rail only, e.g. `Blue Line #107` |
| `trip_id` | string | Joins to `trips.txt` in CTA's GTFS schedule |
| `start_date`, `start_time` | string | Scheduled trip start |
| `direction_id` | int8 | Rail only |
| `lat`, `lon` | float64 | Position, degrees |
| `bearing` | float32 | Bus only |
| `vehicle_ts` | int64 | When the vehicle reported this position, epoch seconds |
| `stop_id` | string | Rail only: the stop the train is at or heading to |

A row is written only when a vehicle's reported timestamp or position changed since the previous poll.
A failed poll leaves a gap; nothing is filled in.

## Query

```sql
-- DuckDB
SELECT route_id, count(DISTINCT vehicle_id) AS vehicles
FROM read_parquet('https://raw.githubusercontent.com/SamEhrlich/cta-realtime-archive/main/positions/2026/12/2026-12-05.parquet')
GROUP BY 1 ORDER BY 2 DESC;
```

## Data source and terms

Data provided by the Chicago Transit Authority and used under CTA's
[Developer License Agreement and Terms of Use](https://www.transitchicago.com/developers/terms/).
This project is not affiliated with, sponsored by, or endorsed by CTA. CTA makes no warranty as to the
accuracy or completeness of the data.
