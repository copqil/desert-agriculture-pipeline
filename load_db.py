"""CEN2901 load step: run one collection and store it in PostgreSQL.

1. Runs collector.py (same options: --out, --sample), which saves the raw files of the run.
2. Reads the static irrigation records from the stream of the `irrigation` service.
3. Stores everything in the database with upserts, so a repeated run never duplicates rows.

The database connection is taken from the PGHOST, PGDATABASE, PGUSER and PGPASSWORD
environment variables (set in compose.yaml).
"""
import argparse
import json
import os
import time
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from urllib.request import urlopen

import psycopg
from psycopg.types.json import Jsonb

import collector

# The same representative point that collector.py requests.
REGION = {"name": "Buraydah, Qassim", "latitude": 26.36, "longitude": 43.97}
SOURCE_NAMES = {"nasa": "nasa_power", "open_meteo": "open_meteo"}
STREAM_URL = os.environ.get("IRRIGATION_URL", "http://irrigation:8765/stream")
DUNAM_TO_HECTARE = Decimal("0.1")

UPSERT_REGION = """
    INSERT INTO regions (name, latitude, longitude)
    VALUES (%(name)s, %(latitude)s, %(longitude)s)
    ON CONFLICT (name) DO UPDATE
        SET latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude
    RETURNING region_id
"""

INSERT_RAW = """
    INSERT INTO raw_api_responses (region_id, source, request_url, http_status, response_json, retrieved_at)
    VALUES (%s, %s, %s, %s, %s, %s)
"""

UPSERT_CLIMATE = """
    INSERT INTO climate_daily (region_id, date_utc, t2m, prectotcorr, et0_fao_evapotranspiration)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (region_id, date_utc) DO UPDATE
        SET t2m = EXCLUDED.t2m,
            prectotcorr = EXCLUDED.prectotcorr,
            et0_fao_evapotranspiration = EXCLUDED.et0_fao_evapotranspiration
"""

# Daily deficit = ET0 - rainfall. The 7-day value is stored only when all 7 days are present.
UPSERT_METRICS = """
    INSERT INTO daily_metrics (region_id, date_utc, daily_water_deficit_mm, deficit_7day_mm)
    SELECT region_id, date_utc, deficit,
           CASE WHEN count(deficit) OVER week = 7 THEN sum(deficit) OVER week END
    FROM (
        SELECT region_id, date_utc, et0_fao_evapotranspiration - prectotcorr AS deficit
        FROM climate_daily
        WHERE region_id = %s
    ) AS daily
    WINDOW week AS (PARTITION BY region_id ORDER BY date_utc
                    RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW)
    ON CONFLICT (region_id, date_utc) DO UPDATE
        SET daily_water_deficit_mm = EXCLUDED.daily_water_deficit_mm,
            deficit_7day_mm = EXCLUDED.deficit_7day_mm
"""

UPSERT_IRRIGATION = """
    INSERT INTO irrigation_stats
        (region_id, branch_name, survey_source, year, total_area_hectares, irrigated_area_hectares)
    VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (branch_name, survey_source, year) DO UPDATE
        SET region_id = EXCLUDED.region_id,
            total_area_hectares = EXCLUDED.total_area_hectares,
            irrigated_area_hectares = EXCLUDED.irrigated_area_hectares
"""

INSERT_RUN = """
    INSERT INTO ingestion_runs (run_id, region_id, source, status, rows_loaded, newest_timestamp)
    VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (run_id) DO NOTHING
"""


def connect():
    """Wait for the database for up to one minute, then give up."""
    for attempt in range(30):
        try:
            return psycopg.connect()
        except psycopg.OperationalError as exc:
            error = exc
            time.sleep(2)
    raise SystemExit(f"Database not reachable: {error}")


def read_stream():
    """Return the records of the irrigation stream (about 25 seconds: one record per second)."""
    for attempt in range(5):
        try:
            with urlopen(STREAM_URL, timeout=30) as response:
                return [json.loads(line) for line in response if line.strip()]
        except OSError as exc:
            error = exc
            time.sleep(2)
    raise OSError(f"irrigation stream not reachable: {error}")


def irrigation_rows(events, qassim_region_id):
    for event in events:
        record = event["record"]
        if event["source"] == "SIO":
            # SIO branches are not administrative regions, so there is no region link.
            yield (None, record["الفرع"], "SIO", int(record["السنة"]),
                   record["إجمالي_المساحة_الكلية_هكتار"], record["إجمالي_المساحة_المروية_هكتار"])
        elif event["source"] == "GASTAT":
            # GASTAT reports the Qassim holdings area in dunams; the table stores hectares.
            hectares = (Decimal(record["holdings_area_dunam"]) * DUNAM_TO_HECTARE).quantize(Decimal("0.01"))
            yield (qassim_region_id, record["region"], "GASTAT", int(record["reference_year"]),
                   hectares, None)
        else:
            raise ValueError(f"Unknown irrigation source: {event['source']!r}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample", action="store_true")
    parser.add_argument("--out", type=Path, default=Path("output"))
    args = parser.parse_args()

    # 1. Collect. collector.py reads the same command-line options and saves the run folder.
    collector.main()
    run = sorted(p for p in args.out.glob("run_*") if p.is_dir())[-1]
    payloads = {name: json.loads((run / f"{name}.json").read_text(encoding="utf-8"))
                for name in SOURCE_NAMES}
    sources = json.loads((run / "sources.json").read_text(encoding="utf-8"))
    rows = list(collector.daily_rows(payloads["nasa"], payloads["open_meteo"]))
    newest_day = datetime.fromisoformat(max(r["date_utc"] for r in rows)).replace(tzinfo=timezone.utc)

    # 2. Read the static irrigation stream.
    try:
        events, stream_error = read_stream(), None
    except OSError as exc:
        events, stream_error = [], str(exc)

    # 3. Store. One transaction: either the whole run is stored or nothing is.
    with connect() as conn, conn.cursor() as cur:
        region_id = cur.execute(UPSERT_REGION, REGION).fetchone()[0]

        for name, source in SOURCE_NAMES.items():
            live = "retrieved_at_utc" in sources[name]
            cur.execute(INSERT_RAW, (
                region_id,
                source if live else f"{source}_sample",
                sources[name]["url"],
                200 if live else 0,          # 0 = bundled sample file, no HTTP request was made
                Jsonb(payloads[name]),
                sources[name].get("retrieved_at_utc", datetime.now(timezone.utc).isoformat()),
            ))
            cur.execute(INSERT_RUN, (f"{run.name}:{source}", region_id, source, "success",
                                     len(rows), newest_day))

        cur.executemany(UPSERT_CLIMATE, [
            (region_id, r["date_utc"], r["temperature_c"], r["rain_mm"], r["et0_mm"]) for r in rows
        ])
        cur.execute(UPSERT_METRICS, (region_id,))

        irrigation = list(irrigation_rows(events, region_id))
        cur.executemany(UPSERT_IRRIGATION, irrigation)
        cur.execute(INSERT_RUN, (f"{run.name}:irrigation_stream", None, "irrigation_stream",
                                 "failed" if stream_error else "success", len(irrigation), None))

        print(f"Run {run.name} stored in the database.")
        if stream_error:
            print(f"WARNING: {stream_error}")
        print("Rows per table:")
        for table in ("regions", "raw_api_responses", "climate_daily", "daily_metrics",
                      "irrigation_stats", "ingestion_runs", "soil_hourly"):
            count = cur.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            print(f"  {table:<18} {count}")


if __name__ == "__main__":
    main()
