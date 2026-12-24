# Alpine Lift Tracker

Automated, append-only ingestion pipeline tracking live Alpine ski resort lift and piste operational reliability using immutable Parquet snapshots and DuckDB SQL analytics.

See [docs/scraping_strategy.md](docs/scraping_strategy.md) for the full strategy and normalized schema (Section 3).

## Scope (Phase 1 & Phase 2)

- **Tier C — Intermaps adapter** (`winter.intermaps.com`): live XHR JSON ingestion for **Ski Arlberg** (`skiarlberg`, tracking connector lift **Auenfeldjet** `L_41491`) and **Davos Klosters** (`davos/swiss`).
- **Tier B — open-piste** (`open-piste.raed.dev`): daily R2 Parquet snapshots normalized for tracked French Alpine resorts.
- **Tier B — LiftRadar** (`liftradar.eu`): `index.json` resort-level metrics (with `ETag` conditional caching) plus rolling run and lift-level history for tracked resorts.
- **Weather — Open-Meteo** (`open-meteo.com`): automated daily archival of yesterday's complete 24h hourly ridge-level weather (wind, gusts, direction, temperature, freezing level, snowfall) for every destination in `config/resorts.yaml`.

## Data Layout (Immutable Parquet)

Every run writes strictly immutable ZSTD-compressed Parquet files—existing files are **never overwritten**:

- `data/{season}/{month}/{YYYY-MM-DD}_{slot}.parquet` — Normalized `daily_status_snapshots` (if a second run occurs for the same date & slot, an immutable `_{HHMMSS}Z` suffix is appended).
- `data/registry/{YYYY-MM-DD}_{slot}_entities.parquet` — Entity metadata catalog snapshots (`entities`).
- `data/liftradar/metrics/{season}/{month}/{YYYY-MM-DD}_{slot}.parquet` — `daily_resort_metrics` rows from LiftRadar.
- `data/liftradar/history/{YYYY-MM-DD}/{country}_{id}_{runs|lifts}.parquet` — Rolling LiftRadar history archives.
- `data/weather/hourly/{season}/{month}/{YYYY-MM-DD}.parquet` — Hourly ridge-level Open-Meteo weather (one file per day across all registered destinations).

Raw upstream downloads and `ETag` cache state live in gitignored `.cache/`.

## Quickstart

```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# Run full Phase 1–2 ingestion (Intermaps + Tier B + yesterday's Open-Meteo weather)
alpine-lift-tracker run

# Backfill a range of historical Open-Meteo hourly weather days
alpine-lift-tracker fetch-weather --start 2026-12-23 --end 2026-12-24

# Verify latest snapshot with DuckDB
alpine-lift-tracker verify

# Build an optional local DuckDB database with Section 4 analytical views (gitignored)
alpine-lift-tracker build-db --db-path local.duckdb

# Run unit tests (also enforces Open-Meteo coords on every destination in config/resorts.yaml)
pytest -v
```

## Standard Checklist for Adding a Resort

1. Add the destination entry to `config/resorts.yaml` with **required** `latitude`, `longitude`, and `ridge_elev_m` (used automatically by Open-Meteo).
2. Add one or more sector entries with verified `provider`, `endpoint_slug_or_url`, and optional `liftradar_id`.
3. Optionally tag strategic connectors/highpoints/valley runs under `entity_tags`.
4. Run `pytest -v` — `tests/test_registry.py` verifies schema integrity and Open-Meteo coordinate coverage.
5. Optionally backfill prior weather days with `alpine-lift-tracker fetch-weather --start YYYY-MM-DD --end YYYY-MM-DD`.

## Querying Snapshots Directly with DuckDB

```sql
SELECT local_date, poll_slot, sector_id, entity_type, normalized_status, COUNT(*) AS n
FROM read_parquet('data/*/*/*.parquet')
GROUP BY ALL
ORDER BY local_date DESC, sector_id, entity_type;
```

## Data Attribution (CC BY 4.0)

- **LiftRadar**: [liftradar.eu](https://liftradar.eu/) (CC BY 4.0; includes OpenSkiData `map_*` references © OpenStreetMap contributors, ODbL).
- **open-piste**: [open-piste.raed.dev](https://open-piste.raed.dev/) (CC BY 4.0; original data from Lumiplan resort bulletins).
- **Open-Meteo**: [open-meteo.com](https://open-meteo.com/) (CC BY 4.0; hourly ridge-level weather forecasts & ERA5 archive).
