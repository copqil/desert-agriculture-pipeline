"""CEN2901 pipeline service: scheduled ingestion, transformation and load.

What it does
  * every hour   : one Open-Meteo request per active region (hourly soil data, daily ET0)
  * once a day   : one NASA POWER request per active region (daily weather values)
  * at start-up  : reads the static irrigation records from the `irrigation` stream
Every response is stored unchanged first (raw_api_responses), then flattened, checked and
loaded with upserts, so repeating a run never duplicates rows. After each load the daily
water-deficit metrics of the region are recalculated.

Run modes
  python pipeline.py          start the scheduler (the normal mode of the `weather` service)
  python pipeline.py --once   run every job one time and exit

The database connection is read from PGHOST, PGDATABASE, PGUSER and PGPASSWORD.
"""
import argparse
import csv
import json
import math
import os
import time
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import psycopg
from apscheduler.schedulers.blocking import BlockingScheduler
from psycopg.types.json import Jsonb

BASE = Path(__file__).resolve().parent
NASA_URL = os.environ.get("NASA_URL", "https://power.larc.nasa.gov/api/temporal/daily/point")
METEO_URL = os.environ.get("OPEN_METEO_URL", "https://api.open-meteo.com/v1/forecast")
STREAM_URL = os.environ.get("IRRIGATION_URL", "http://irrigation:8765/stream")
USER_AGENT = "CEN2901-AgroClimate/1.0"

BACKFILL_DAYS = 30       # history requested the first time a region is loaded
NASA_OVERLAP_DAYS = 10   # NASA POWER fills in and revises recent days, so they are re-requested
METEO_OVERLAP_DAYS = 2   # short overlap that also recovers a failed hourly run
METEO_MAX_PAST_DAYS = 92  # limit of the Open-Meteo forecast API
PAUSE_SECONDS = 1        # pause between two requests to the same provider (fair use)

# NASA POWER parameter -> column of climate_daily
NASA_PARAMS = {
    "T2M": "t2m",
    "T2M_MAX": "t2m_max",
    "T2M_MIN": "t2m_min",
    "PRECTOTCORR": "prectotcorr",
    "ALLSKY_SFC_SW_DWN": "allsky_sfc_sw_dwn",
    "WS10M": "ws10m",
    "RH2M": "rh2m",
}
ET0 = "et0_fao_evapotranspiration"
SOIL_MOISTURE = ["soil_moisture_0_to_1cm", "soil_moisture_3_to_9cm"]
SOIL_TEMPERATURE = ["soil_temperature_6cm", "soil_temperature_18cm", "soil_temperature_54cm"]
SOIL_VARS = SOIL_MOISTURE + SOIL_TEMPERATURE
DUNAM_TO_HECTARE = Decimal("0.1")


# --------------------------------------------------------------------------
# SQL
# --------------------------------------------------------------------------
UPSERT_REGION = """
    INSERT INTO regions (name, latitude, longitude, is_active)
    VALUES (%(name)s, %(latitude)s, %(longitude)s, %(is_active)s)
    ON CONFLICT (name) DO UPDATE
        SET latitude = EXCLUDED.latitude, longitude = EXCLUDED.longitude,
            is_active = EXCLUDED.is_active
"""

INSERT_RAW = """
    INSERT INTO raw_api_responses (region_id, source, request_url, http_status, response_json, retrieved_at)
    VALUES (%s, %s, %s, %s, %s, %s)
"""

# A value that the source did not deliver this time never erases a value stored earlier.
UPSERT_NASA = """
    INSERT INTO climate_daily
        (region_id, date_utc, t2m, t2m_max, t2m_min, prectotcorr, allsky_sfc_sw_dwn, ws10m, rh2m)
    VALUES (%(region_id)s, %(date_utc)s, %(t2m)s, %(t2m_max)s, %(t2m_min)s, %(prectotcorr)s,
            %(allsky_sfc_sw_dwn)s, %(ws10m)s, %(rh2m)s)
    ON CONFLICT (region_id, date_utc) DO UPDATE SET
        t2m = COALESCE(EXCLUDED.t2m, climate_daily.t2m),
        t2m_max = COALESCE(EXCLUDED.t2m_max, climate_daily.t2m_max),
        t2m_min = COALESCE(EXCLUDED.t2m_min, climate_daily.t2m_min),
        prectotcorr = COALESCE(EXCLUDED.prectotcorr, climate_daily.prectotcorr),
        allsky_sfc_sw_dwn = COALESCE(EXCLUDED.allsky_sfc_sw_dwn, climate_daily.allsky_sfc_sw_dwn),
        ws10m = COALESCE(EXCLUDED.ws10m, climate_daily.ws10m),
        rh2m = COALESCE(EXCLUDED.rh2m, climate_daily.rh2m)
"""

UPSERT_ET0 = """
    INSERT INTO climate_daily (region_id, date_utc, et0_fao_evapotranspiration)
    VALUES (%(region_id)s, %(date_utc)s, %(et0)s)
    ON CONFLICT (region_id, date_utc) DO UPDATE SET
        et0_fao_evapotranspiration =
            COALESCE(EXCLUDED.et0_fao_evapotranspiration, climate_daily.et0_fao_evapotranspiration)
"""

UPSERT_SOIL = """
    INSERT INTO soil_hourly
        (region_id, ts, soil_moisture_0_to_1cm, soil_moisture_3_to_9cm,
         soil_temperature_6cm, soil_temperature_18cm, soil_temperature_54cm)
    VALUES (%(region_id)s, %(ts)s, %(soil_moisture_0_to_1cm)s, %(soil_moisture_3_to_9cm)s,
            %(soil_temperature_6cm)s, %(soil_temperature_18cm)s, %(soil_temperature_54cm)s)
    ON CONFLICT (region_id, ts) DO UPDATE SET
        soil_moisture_0_to_1cm = COALESCE(EXCLUDED.soil_moisture_0_to_1cm, soil_hourly.soil_moisture_0_to_1cm),
        soil_moisture_3_to_9cm = COALESCE(EXCLUDED.soil_moisture_3_to_9cm, soil_hourly.soil_moisture_3_to_9cm),
        soil_temperature_6cm = COALESCE(EXCLUDED.soil_temperature_6cm, soil_hourly.soil_temperature_6cm),
        soil_temperature_18cm = COALESCE(EXCLUDED.soil_temperature_18cm, soil_hourly.soil_temperature_18cm),
        soil_temperature_54cm = COALESCE(EXCLUDED.soil_temperature_54cm, soil_hourly.soil_temperature_54cm)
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
    INSERT INTO ingestion_runs
        (run_id, region_id, source, status, rows_loaded, rows_rejected, newest_timestamp)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (run_id) DO NOTHING
"""


# --------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------
def log(message):
    print(f"{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S}Z  {message}", flush=True)


def connect():
    """Wait for the database for up to one minute, then give up."""
    for _ in range(30):
        try:
            return psycopg.connect()
        except psycopg.OperationalError as exc:
            error = exc
            time.sleep(2)
    raise SystemExit(f"Database not reachable: {error}")


def fetch_json(url):
    request = Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urlopen(request, timeout=60) as response:
            return response.status, json.loads(response.read())
    except HTTPError as exc:
        detail = exc.read(300).decode("utf-8", "replace")
        raise OSError(f"HTTP {exc.code} from {url.split('?')[0]}: {detail}") from exc


def number(value, fill=None):
    """A measurement as a number, or None when the source did not deliver it."""
    if value is None or value == fill:
        return None
    if isinstance(value, bool) or not isinstance(value, (float, int)) or not math.isfinite(value):
        raise ValueError(f"Invalid measurement: {value!r}")
    return value


def outside(value, low, high):
    return value is not None and not low <= value <= high


# --------------------------------------------------------------------------
# Transformation and validation (no database, no network: easy to test)
# --------------------------------------------------------------------------
def nasa_rows(payload):
    """Flatten a NASA POWER response into one row per UTC day."""
    header = payload["header"]
    if header["time_standard"] != "UTC":
        raise ValueError("NASA POWER did not return UTC days.")
    if payload["parameters"]["PRECTOTCORR"]["units"] != "mm/day":
        raise ValueError("Unexpected rainfall unit from NASA POWER.")
    series = payload["properties"]["parameter"]
    missing = [p for p in NASA_PARAMS if p not in series]
    if missing:
        raise ValueError(f"NASA POWER response lacks {missing}")
    fill = header["fill_value"]
    for key in sorted(series["T2M"]):
        row = {"date_utc": date(int(key[:4]), int(key[4:6]), int(key[6:8]))}
        for parameter, column in NASA_PARAMS.items():
            row[column] = number(series[parameter].get(key), fill)
        yield row


def climate_problem(row):
    """Reason why a daily row must be rejected, or None when it is acceptable."""
    if outside(row["prectotcorr"], 0, 2000):
        return "rainfall out of range"
    if outside(row["rh2m"], 0, 100):
        return "relative humidity out of range"
    if any(outside(row[c], -60, 70) for c in ("t2m", "t2m_max", "t2m_min")):
        return "temperature out of range"
    if row["t2m_min"] is not None and row["t2m_max"] is not None and row["t2m_min"] > row["t2m_max"]:
        return "minimum temperature above maximum"
    if outside(row["allsky_sfc_sw_dwn"], 0, 60) or outside(row["ws10m"], 0, 150):
        return "radiation or wind out of range"
    return None


def meteo_rows(payload, now):
    """Flatten an Open-Meteo response into daily ET0 rows and hourly soil rows.

    Only completed days and hours that have already passed are kept, so no forecast
    for the future is stored as if it were a past value.
    """
    if payload["utc_offset_seconds"] != 0:
        raise ValueError("Open-Meteo did not return UTC times.")
    if payload["daily_units"][ET0] != "mm":
        raise ValueError("Unexpected ET0 unit from Open-Meteo.")
    daily = payload["daily"]
    if len(daily["time"]) != len(set(daily["time"])):
        raise ValueError("Duplicate dates in Open-Meteo data.")
    et0_rows = [
        {"date_utc": date.fromisoformat(day), "et0": number(value)}
        for day, value in zip(daily["time"], daily[ET0], strict=True)
        if date.fromisoformat(day) < now.date()
    ]
    hourly = payload["hourly"]
    if len(hourly["time"]) != len(set(hourly["time"])):
        raise ValueError("Duplicate hours in Open-Meteo data.")
    soil_rows = []
    for index, stamp in enumerate(hourly["time"]):
        ts = datetime.fromisoformat(stamp).replace(tzinfo=timezone.utc)
        if ts > now:
            continue
        row = {"ts": ts}
        for variable in SOIL_VARS:
            row[variable] = number(hourly[variable][index])
        soil_rows.append(row)
    return et0_rows, soil_rows


def soil_problem(row):
    if any(outside(row[c], 0, 1) for c in SOIL_MOISTURE):
        return "soil moisture outside 0 to 1"
    if any(outside(row[c], -40, 90) for c in SOIL_TEMPERATURE):
        return "soil temperature out of range"
    return None


def split_rows(rows, problem, value_columns):
    """Return (good rows, number rejected). Rows without any value are dropped silently."""
    good, rejected = [], 0
    for row in rows:
        if all(row[c] is None for c in value_columns):
            continue
        reason = problem(row)
        if reason:
            rejected += 1
            log(f"  rejected {row.get('date_utc') or row.get('ts')}: {reason}")
        else:
            good.append(row)
    return good, rejected


def irrigation_rows(events, region_ids):
    for event in events:
        record = event["record"]
        if event["source"] == "SIO":
            # SIO branches are not administrative regions, so there is no region link.
            yield (None, record["الفرع"], "SIO", int(record["السنة"]),
                   record["إجمالي_المساحة_الكلية_هكتار"], record["إجمالي_المساحة_المروية_هكتار"])
        elif event["source"] == "GASTAT":
            # GASTAT reports the Qassim holdings area in dunams; the table stores hectares.
            hectares = (Decimal(record["holdings_area_dunam"]) * DUNAM_TO_HECTARE).quantize(Decimal("0.01"))
            yield (region_ids.get("Buraydah, Qassim"), record["region"], "GASTAT",
                   int(record["reference_year"]), hectares, None)
        else:
            raise ValueError(f"Unknown irrigation source: {event['source']!r}")


# --------------------------------------------------------------------------
# Request planning: how far back each request has to go
# --------------------------------------------------------------------------
def nasa_url(cur, region, today):
    window_start = today - timedelta(days=BACKFILL_DAYS)
    end = today - timedelta(days=1)
    newest, stored = cur.execute(
        "SELECT max(date_utc), count(*) FROM climate_daily "
        "WHERE region_id = %s AND t2m IS NOT NULL AND date_utc BETWEEN %s AND %s",
        (region["region_id"], window_start, end)).fetchone()
    if newest is None or stored < (newest - window_start).days + 1:
        start = window_start          # first load, or a gap in the stored history
    else:
        start = max(window_start, newest - timedelta(days=NASA_OVERLAP_DAYS))
    query = {
        "parameters": ",".join(NASA_PARAMS), "community": "AG",
        "latitude": region["latitude"], "longitude": region["longitude"],
        "start": start.strftime("%Y%m%d"), "end": end.strftime("%Y%m%d"),
        "format": "JSON", "time-standard": "UTC",
    }
    return f"{NASA_URL}?{urlencode(query)}"


def meteo_url(cur, region, today):
    newest_soil, newest_et0 = cur.execute(
        "SELECT (SELECT (max(ts) AT TIME ZONE 'UTC')::date FROM soil_hourly WHERE region_id = %(id)s),"
        "       (SELECT max(date_utc) FROM climate_daily WHERE region_id = %(id)s"
        "          AND et0_fao_evapotranspiration IS NOT NULL)",
        {"id": region["region_id"]}).fetchone()
    if newest_soil is None or newest_et0 is None:
        past_days = BACKFILL_DAYS
    else:
        past_days = (today - min(newest_soil, newest_et0)).days + METEO_OVERLAP_DAYS
    past_days = max(METEO_OVERLAP_DAYS, min(past_days, METEO_MAX_PAST_DAYS))
    query = {
        "latitude": region["latitude"], "longitude": region["longitude"],
        "hourly": ",".join(SOIL_VARS), "daily": ET0, "timezone": "GMT",
        "past_days": past_days, "forecast_days": 1,
    }
    return f"{METEO_URL}?{urlencode(query)}"


# --------------------------------------------------------------------------
# Jobs
# --------------------------------------------------------------------------
def sync_regions(conn):
    """Copy regions.csv into the regions table and return the active regions."""
    with (BASE / "regions.csv").open(encoding="utf-8-sig", newline="") as stream:
        listed = [dict(row, is_active=row["is_active"].strip().lower() == "true")
                  for row in csv.DictReader(stream)]
    with conn.cursor() as cur:
        cur.executemany(UPSERT_REGION, listed)
    conn.commit()
    return active_regions(conn)


def active_regions(conn):
    with conn.cursor() as cur:
        cur.execute("SELECT region_id, name, latitude, longitude FROM regions "
                    "WHERE is_active ORDER BY region_id")
        return [dict(zip(("region_id", "name", "latitude", "longitude"), row)) for row in cur]


def load_source(source, build_url, store):
    """Run one source for every active region. A failure in one region does not stop the others."""
    started = datetime.now(timezone.utc)
    stamp = started.strftime("%Y%m%dT%H%M%SZ")
    with connect() as conn:
        regions = active_regions(conn)
    log(f"{source}: {len(regions)} active region(s)")
    for position, region in enumerate(regions):
        if position:
            time.sleep(PAUSE_SECONDS)
        run_id = f"{stamp}:{source}:{region['region_id']}"
        try:
            with connect() as conn, conn.cursor() as cur:
                url = build_url(cur, region, started.date())
                status, payload = fetch_json(url)
                retrieved = datetime.now(timezone.utc)
                cur.execute(INSERT_RAW, (region["region_id"], source, url, status,
                                         Jsonb(payload), retrieved))
                loaded, rejected, newest = store(cur, region, payload, retrieved)
                cur.execute(UPSERT_METRICS, (region["region_id"],))
                cur.execute(INSERT_RUN, (run_id, region["region_id"], source, "success",
                                         loaded, rejected, newest))
            log(f"  {region['name']}: {loaded} rows loaded, {rejected} rejected")
        except Exception as exc:  # the run is recorded as failed and the next hour retries
            log(f"  {region['name']}: FAILED ({type(exc).__name__}: {exc})")
            with connect() as conn:
                conn.execute(INSERT_RUN, (run_id, region["region_id"], source, "failed", 0, 0, None))


def store_nasa(cur, region, payload, retrieved):
    rows, rejected = split_rows(nasa_rows(payload), climate_problem, list(NASA_PARAMS.values()))
    cur.executemany(UPSERT_NASA, [dict(row, region_id=region["region_id"]) for row in rows])
    newest = max((row["date_utc"] for row in rows), default=None)
    newest = newest and datetime(newest.year, newest.month, newest.day, tzinfo=timezone.utc)
    return len(rows), rejected, newest


def store_meteo(cur, region, payload, retrieved):
    et0_rows, soil_rows = meteo_rows(payload, retrieved)
    et0_rows = [row for row in et0_rows if row["et0"] is not None]
    bad_et0 = [row for row in et0_rows if row["et0"] < 0]
    et0_rows = [row for row in et0_rows if row["et0"] >= 0]
    soil_rows, bad_soil = split_rows(soil_rows, soil_problem, SOIL_VARS)
    cur.executemany(UPSERT_ET0, [dict(row, region_id=region["region_id"]) for row in et0_rows])
    cur.executemany(UPSERT_SOIL, [dict(row, region_id=region["region_id"]) for row in soil_rows])
    newest = max((row["ts"] for row in soil_rows), default=None)
    return len(et0_rows) + len(soil_rows), len(bad_et0) + bad_soil, newest


def job_nasa():
    load_source("nasa_power", nasa_url, store_nasa)


def job_meteo():
    load_source("open_meteo", meteo_url, store_meteo)


def job_irrigation():
    """Read the static stream once (about 25 seconds: one record per second)."""
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    run_id = f"{stamp}:irrigation_stream"
    try:
        for attempt in range(5):
            try:
                with urlopen(STREAM_URL, timeout=30) as response:
                    events = [json.loads(line) for line in response if line.strip()]
                break
            except OSError:
                if attempt == 4:
                    raise
                time.sleep(2)
        with connect() as conn, conn.cursor() as cur:
            region_ids = dict(cur.execute("SELECT name, region_id FROM regions").fetchall())
            rows = list(irrigation_rows(events, region_ids))
            cur.executemany(UPSERT_IRRIGATION, rows)
            cur.execute(INSERT_RUN, (run_id, None, "irrigation_stream", "success", len(rows), 0, None))
        log(f"irrigation_stream: {len(rows)} records loaded")
    except Exception as exc:
        log(f"irrigation_stream: FAILED ({type(exc).__name__}: {exc})")
        with connect() as conn:
            conn.execute(INSERT_RUN, (run_id, None, "irrigation_stream", "failed", 0, 0, None))


def summary():
    tables = ("regions", "raw_api_responses", "climate_daily", "soil_hourly", "daily_metrics",
              "irrigation_stats", "ingestion_runs")
    with connect() as conn:
        counts = {t: conn.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in tables}
    log("Rows per table: " + ", ".join(f"{t} {n}" for t, n in counts.items()))


def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--once", action="store_true", help="run every job one time and exit")
    args = parser.parse_args()

    with connect() as conn:
        regions = sync_regions(conn)
    log("Active regions: " + ", ".join(r["name"] for r in regions))

    job_irrigation()
    job_nasa()
    job_meteo()
    summary()
    if args.once:
        return

    # If the computer was asleep at the scheduled minute, the job still runs when it wakes up
    # (within the grace time), and several missed runs are merged into one.
    scheduler = BlockingScheduler(timezone=timezone.utc, job_defaults={"coalesce": True})
    scheduler.add_job(job_meteo, "cron", minute=5, id="open_meteo_hourly", misfire_grace_time=55 * 60)
    scheduler.add_job(job_nasa, "cron", hour=6, minute=20, id="nasa_power_daily",
                      misfire_grace_time=12 * 3600)
    scheduler.add_job(summary, "cron", minute=10, id="summary", misfire_grace_time=55 * 60)
    log("Scheduler started: Open-Meteo every hour at :05 UTC, NASA POWER every day at 06:20 UTC")
    scheduler.start()


if __name__ == "__main__":
    main()
