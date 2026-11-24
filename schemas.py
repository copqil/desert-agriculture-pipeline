"""CEN2901 validation schemas (Pandera).

Every batch of rows is checked against one of these schemas before it is loaded.
A row that breaks a rule is left out of the load and counted in ingestion_runs.rows_rejected.

Run `python schemas.py` to see the schemas reject a few deliberately wrong rows.
"""
import pandas as pd
import pandera.pandas as pa
from pandera.errors import SchemaErrors


def measurement(low, high, description):
    """A numeric column that may be missing but must be inside [low, high] when present."""
    return pa.Column(float, pa.Check.in_range(low, high), nullable=True, coerce=True,
                     description=description)


# Daily values from NASA POWER, one row per region and UTC day.
CLIMATE_SCHEMA = pa.DataFrameSchema(
    {
        "date_utc": pa.Column("datetime64[ns]", coerce=True, description="UTC day"),
        "t2m": measurement(-60, 70, "mean air temperature at 2 m, degrees Celsius"),
        "t2m_max": measurement(-60, 70, "maximum air temperature at 2 m, degrees Celsius"),
        "t2m_min": measurement(-60, 70, "minimum air temperature at 2 m, degrees Celsius"),
        "prectotcorr": measurement(0, 2000, "corrected rainfall, mm per day"),
        "allsky_sfc_sw_dwn": measurement(0, 60, "solar radiation at the surface, MJ per m2 per day"),
        "ws10m": measurement(0, 150, "wind speed at 10 m, m per second"),
        "rh2m": measurement(0, 100, "relative humidity at 2 m, percent"),
    },
    checks=pa.Check(
        lambda df: df["t2m_min"].isna() | df["t2m_max"].isna() | (df["t2m_min"] <= df["t2m_max"]),
        error="minimum temperature above maximum",
    ),
    unique=["date_utc"],
    strict=True,
    name="climate_daily (NASA POWER)",
)

# Daily reference evapotranspiration from Open-Meteo.
ET0_SCHEMA = pa.DataFrameSchema(
    {
        "date_utc": pa.Column("datetime64[ns]", coerce=True, description="UTC day"),
        "et0": measurement(0, 30, "FAO reference evapotranspiration, mm per day"),
    },
    unique=["date_utc"],
    strict=True,
    name="climate_daily (Open-Meteo ET0)",
)

# Hourly soil values from Open-Meteo, one row per region and UTC hour.
SOIL_SCHEMA = pa.DataFrameSchema(
    {
        "ts": pa.Column("datetime64[ns, UTC]", coerce=True, description="UTC hour"),
        "soil_moisture_0_to_1cm": measurement(0, 1, "volumetric water content, m3 per m3"),
        "soil_moisture_3_to_9cm": measurement(0, 1, "volumetric water content, m3 per m3"),
        "soil_temperature_6cm": measurement(-40, 90, "soil temperature, degrees Celsius"),
        "soil_temperature_18cm": measurement(-40, 90, "soil temperature, degrees Celsius"),
        "soil_temperature_54cm": measurement(-40, 90, "soil temperature, degrees Celsius"),
    },
    unique=["ts"],
    strict=True,
    name="soil_hourly (Open-Meteo)",
)

# Static irrigation records from the stream.
IRRIGATION_SCHEMA = pa.DataFrameSchema(
    {
        "branch_name": pa.Column(str, pa.Check.str_length(min_value=1)),
        "survey_source": pa.Column(str, pa.Check.isin(["SIO", "GASTAT"])),
        "year": pa.Column(int, pa.Check.in_range(1990, 2100), coerce=True),
        "total_area_hectares": measurement(0, 100_000_000, "total area, hectares"),
        "irrigated_area_hectares": measurement(0, 100_000_000, "irrigated area, hectares"),
    },
    checks=pa.Check(
        lambda df: df["total_area_hectares"].isna() | df["irrigated_area_hectares"].isna()
        | (df["irrigated_area_hectares"] <= df["total_area_hectares"]),
        error="irrigated area larger than total area",
    ),
    unique=["branch_name", "survey_source", "year"],
    strict=True,
    name="irrigation_stats",
)


def validate(rows, schema, columns=None):
    """Check a list of row dictionaries against a schema.

    Returns (good_rows, problems): the rows that passed, unchanged, and one
    (row_number, reason) pair for every rule that a rejected row broke.
    A structural error (missing column, wrong type for a whole column) raises ValueError,
    because then the whole batch cannot be trusted.
    """
    if not rows:
        return [], []
    frame = pd.DataFrame(rows)
    if columns:
        frame = frame[columns]
    try:
        schema.validate(frame, lazy=True)
        return list(rows), []
    except SchemaErrors as exc:
        cases = exc.failure_cases
        if cases["index"].isna().any():
            structural = cases[cases["index"].isna()]
            raise ValueError(f"{schema.name}: {structural[['column', 'check']].to_dict('records')}") from exc
        problems = set()
        for context, column, check, value, index in cases[
                ["schema_context", "column", "check", "failure_case", "index"]].itertuples(index=False):
            if context == "Column":
                problems.add((int(index), f"{column} = {value} breaks {check}"))
            elif "uniqueness" in str(check):
                problems.add((int(index), "duplicate key"))
            else:
                problems.add((int(index), str(check)))
        problems = sorted(problems)
        bad = {index for index, _ in problems}
        return [row for number, row in enumerate(rows) if number not in bad], problems


def demo():
    """Show each schema rejecting deliberately wrong rows (used as evidence in the report)."""
    from datetime import date, datetime, timezone

    def day(n):
        return date(2026, 11, n)

    def climate(d, **changes):
        row = {"date_utc": d, "t2m": 22.1, "t2m_max": 29.4, "t2m_min": 15.0, "prectotcorr": 0.0,
               "allsky_sfc_sw_dwn": 15.2, "ws10m": 3.1, "rh2m": 35.5}
        row.update(changes)
        return row

    def soil(hour, **changes):
        row = {"ts": datetime(2026, 11, 20, hour, tzinfo=timezone.utc),
               "soil_moisture_0_to_1cm": 0.08, "soil_moisture_3_to_9cm": 0.17,
               "soil_temperature_6cm": 21.5, "soil_temperature_18cm": 23.0,
               "soil_temperature_54cm": 25.1}
        row.update(changes)
        return row

    batches = [
        (CLIMATE_SCHEMA, "date_utc", [
            climate(day(1)),
            climate(day(2), prectotcorr=None),                 # missing value: allowed
            climate(day(3), prectotcorr=-999.0),               # fill value that was not removed
            climate(day(4), rh2m=150.0),                       # humidity above 100 %
            climate(day(5), t2m_min=31.0, t2m_max=20.0),       # minimum above maximum
            climate(day(1)),                                   # the same day twice
        ]),
        (SOIL_SCHEMA, "ts", [
            soil(0),
            soil(1, soil_moisture_3_to_9cm=17.0),              # percent instead of a fraction
            soil(2, soil_temperature_6cm=None),                # missing value: allowed
        ]),
        (IRRIGATION_SCHEMA, "branch_name", [
            {"branch_name": "Al-Ahsa", "survey_source": "SIO", "year": 2023,
             "total_area_hectares": 8000.0, "irrigated_area_hectares": 3500.0},
            {"branch_name": "Riyadh", "survey_source": "SIO", "year": 2021,
             "total_area_hectares": None, "irrigated_area_hectares": 2500.0},   # missing: allowed
            {"branch_name": "Qatif", "survey_source": "OTHER", "year": 2022,
             "total_area_hectares": 100.0, "irrigated_area_hectares": 250.0},   # two rules broken
        ]),
    ]
    for schema, key, rows in batches:
        good, problems = validate(rows, schema)
        rejected = len(rows) - len(good)
        print(f"\n{schema.name}: {len(rows)} rows checked, {len(good)} accepted, {rejected} rejected")
        for number, reason in problems:
            print(f"  row {number + 1} ({rows[number][key]}): {reason}")


if __name__ == "__main__":
    demo()
