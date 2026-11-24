# Desert Agriculture Water-Loss Reduction: Agro-Climate Data Engineering Pipeline

CEN2901 Data Engineering project. The pipeline collects weather and soil data for Saudi
agricultural regions, stores it in PostgreSQL and calculates the daily climatic water deficit
(reference evapotranspiration minus rainfall).

## Services

| Service | What it does |
|---|---|
| `irrigation` | Replays the static irrigation records (GASTAT 2017, SIO 2020 to 2023) as a stream, one record per second, on port 8765 of the local machine. |
| `weather` | Runs `pipeline.py`: Open-Meteo every hour, NASA POWER once a day, the irrigation stream once at start-up. Loads everything into the database with upserts. |
| `db` | PostgreSQL 16. The tables are created from `schema.sql` the first time it starts. |
| `grafana` | Dashboard on http://localhost:3000 with a region filter and a time-range filter. It reads the database through the read-only user `grafana_reader`. |

## Run

Start a Docker-compatible engine, open a terminal in this folder, then:

```powershell
docker compose up --build -d
docker compose logs weather
```

The first run requests 30 days of history for each active region. After that the service
keeps running and collects by itself. Open http://localhost:3000 to see the dashboard.

If the database was created before `roles.sql` existed, create the dashboard user once:

```powershell
docker compose exec db psql -U agro -d agro -f /docker-entrypoint-initdb.d/02_roles.sql
```

Useful commands:

```powershell
docker compose ps
docker compose exec db psql -U agro -d agro -c "\dt"
docker compose exec db psql -U agro -d agro -c "SELECT source, status, count(*) FROM ingestion_runs GROUP BY 1, 2"
curl.exe -N http://127.0.0.1:8765/stream
docker compose down
```

`docker compose down` stops the services and keeps the data. Adding `-v` also deletes the
database volume.

## Regions

The regions are listed in `regions.csv`. Only rows with `is_active` set to `true` are
collected. To add a region, change `false` to `true` (or add a row) and run
`docker compose up --build -d` again.

Request volume: one Open-Meteo request per active region per hour and one NASA POWER
request per active region per day. Three regions need 72 and 3 requests a day; six regions
need 144 and 6. The Open-Meteo free tier allows fewer than 10,000 requests a day.

## Files

| File | Purpose |
|---|---|
| `pipeline.py` | Scheduled ingestion, transformation and load. |
| `schemas.py` | Pandera validation schemas. `docker compose run --rm weather python schemas.py` shows them rejecting wrong rows. |
| `regions.csv` | Monitored regions and their coordinates. |
| `schema.sql` | PostgreSQL tables, keys and constraints. |
| `roles.sql` | Read-only database user for the dashboard. |
| `grafana/` | The data source and the dashboard, loaded by Grafana at start-up. |
| `irrigation_server.py` | The static irrigation stream. |
| `irrigation/` | The static records and their source notes. |
| `collector.py`, `sample/` | The first pilot collection (Buraydah, 1 to 7 November 2026) and its saved responses. `python collector.py --sample` replays it offline. |
| `compose.yaml`, `Dockerfile` | Container definitions. |

## Data sources

- NASA POWER Daily API, agroclimatology community: https://power.larc.nasa.gov/
- Open-Meteo Forecast API (CC BY 4.0, non-commercial use): https://open-meteo.com/
- GASTAT Agricultural Holdings Survey and Saudi Irrigation Organization open data: see
  `irrigation/sources.json`.

Both weather sources are gridded model products, so the values are regional indicators and
not farm-level measurements.
