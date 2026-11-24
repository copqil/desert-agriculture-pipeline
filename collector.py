"""CEN2901 first collection exercise. Python 3.10+ (standard library)."""
import argparse
import csv
import json
import math
import os
import tempfile
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

BASE = Path(__file__).resolve().parent
START = date(2026, 11, 1)
END = date(2026, 11, 7)
ET0 = "et0_fao_evapotranspiration"


def requests_for_week():
    site = {"latitude": 26.36, "longitude": 43.97}
    nasa = dict(site, parameters="T2M,PRECTOTCORR", community="AG",
                start=START.strftime("%Y%m%d"), end=END.strftime("%Y%m%d"),
                format="JSON", **{"time-standard": "UTC"})
    meteo = dict(site, start_date=START.isoformat(), end_date=END.isoformat(),
                 daily=ET0, timezone="GMT")
    return {
        "nasa": "https://power.larc.nasa.gov/api/temporal/daily/point?" + urlencode(nasa),
        "open_meteo": "https://historical-forecast-api.open-meteo.com/v1/forecast?" + urlencode(meteo),
    }


def number(value, fill=None):
    if value is None or value == fill:
        return None
    if isinstance(value, bool) or not isinstance(value, (float, int)) or not math.isfinite(value):
        raise ValueError(f"Invalid measurement: {value!r}")
    return value


def daily_rows(nasa, meteo):
    if nasa["header"]["time_standard"] != "UTC" or meteo["utc_offset_seconds"] != 0:
        raise ValueError("Both series must use UTC days.")
    if nasa["parameters"]["PRECTOTCORR"]["units"] != "mm/day" or meteo["daily_units"][ET0] != "mm":
        raise ValueError("Unexpected rainfall or ET0 units.")
    climate = nasa["properties"]["parameter"]
    days = meteo["daily"]["time"]
    if len(days) != len(set(days)):
        raise ValueError("Duplicate dates in Open-Meteo data.")
    et_by_day = dict(zip(days, meteo["daily"][ET0], strict=True))
    fill = nasa["header"]["fill_value"]
    for offset in range((END - START).days + 1):
        day = START + timedelta(days=offset)
        key = day.strftime("%Y%m%d")
        rain = number(climate["PRECTOTCORR"].get(key), fill)
        temp = number(climate["T2M"].get(key), fill)
        et = number(et_by_day.get(day.isoformat()))
        if any(v is not None and v < 0 for v in (rain, et)):
            raise ValueError(f"Negative rainfall or ET0 on {day}")
        deficit = None if rain is None or et is None else round(et - rain, 2)
        yield {"date_utc": day.isoformat(), "site": "Buraydah", "temperature_c": temp,
               "rain_mm": rain, "et0_mm": et, "climatic_deficit_mm": deficit}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample", action="store_true", help="Process the bundled source responses offline")
    parser.add_argument("--out", type=Path, default=Path("output"))
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    final = args.out / datetime.now(timezone.utc).strftime("run_%Y%m%dT%H%M%S_%fZ")
    with tempfile.TemporaryDirectory(dir=args.out) as scratch:
        run = Path(scratch) / "run"
        run.mkdir()
        payloads = {}
        sources = {}
        for name, url in requests_for_week().items():
            if args.sample:
                raw = (BASE / "sample" / f"{name}.json").read_bytes()
                sources[name] = {"url": url, "mode": "bundled snapshot"}
            else:
                try:
                    with urlopen(Request(url, headers={"User-Agent": "CEN2901-AgroClimate/1.0"}), timeout=60) as response:
                        raw = response.read()
                except OSError as exc:
                    raise SystemExit(f"{name}: request failed ({exc}). Retry later or use --sample.") from exc
                sources[name] = {"url": url, "retrieved_at_utc": datetime.now(timezone.utc).isoformat()}
            (run / f"{name}.json").write_bytes(raw)
            payloads[name] = json.loads(raw)
        rows = list(daily_rows(payloads["nasa"], payloads["open_meteo"]))
        with (run / "daily.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)
        (run / "sources.json").write_text(json.dumps(sources, indent=2), encoding="utf-8")
        os.replace(run, final)
    complete = sum(r["climatic_deficit_mm"] is not None for r in rows)
    print(f"{len(rows)} daily rows | {complete} complete rain/ET0 pairs | {final / 'daily.csv'}")


if __name__ == "__main__":
    main()
