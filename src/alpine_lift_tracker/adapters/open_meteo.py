"""Open-Meteo hourly ridge-level weather adapter (recent forecast & historical archive).

Attribution (CC BY 4.0): Open-Meteo (https://open-meteo.com/).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import polars as pl

from alpine_lift_tracker.http_client import PoliteHttpClient
from alpine_lift_tracker.registry import Destination, Registry
from alpine_lift_tracker.schema import WEATHER_HOURLY_SCHEMA, build_dataframe
from alpine_lift_tracker.storage import TZ_ALPINE, weather_hourly_path, write_immutable_parquet

logger = logging.getLogger(__name__)

FORECAST_URL = "https://api.open-meteo.com/v1/forecast"
ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"

FORECAST_HOURLY_VARS = (
    "temperature_2m,relative_humidity_2m,wind_speed_10m,wind_gusts_10m,wind_direction_10m,"
    "freezing_level_height,snowfall,rain,precipitation,snow_depth,"
    "weather_code,cloud_cover,visibility,shortwave_radiation"
)
ARCHIVE_HOURLY_VARS = (
    "temperature_2m,relative_humidity_2m,wind_speed_10m,wind_gusts_10m,wind_direction_10m,"
    "snowfall,rain,precipitation,snow_depth,"
    "weather_code,cloud_cover,shortwave_radiation"
)


@dataclass(frozen=True)
class WeatherSyncResult:
    dates_written: list[str] = field(default_factory=list)
    dates_skipped: list[str] = field(default_factory=list)
    files_written: list[Path] = field(default_factory=list)
    rows_written: int = 0
    errors: list[str] = field(default_factory=list)


def _select_endpoint(
    start_date: date,
    end_date: date,
    *,
    today_alpine: date,
) -> tuple[str, str, str]:
    """Select Open-Meteo forecast (recent high-res) vs. archive (ERA5 multi-year) endpoint."""
    days_old = (today_alpine - start_date).days
    days_end_old = (today_alpine - end_date).days
    if days_old <= 90 and days_end_old <= 60:
        return FORECAST_URL, FORECAST_HOURLY_VARS, "open_meteo_best_match"
    return ARCHIVE_URL, ARCHIVE_HOURLY_VARS, "open_meteo_archive"


def _safe_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(round(float(value)))
    except (ValueError, TypeError):
        return None


def _safe_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None


def parse_open_meteo_response(
    payload: dict[str, Any],
    destination: Destination,
    *,
    model: str,
    target_dates: set[date],
) -> list[dict[str, Any]]:
    """Parse an Open-Meteo hourly JSON response into WEATHER_HOURLY_SCHEMA row dicts."""
    hourly = payload.get("hourly") or {}
    times = hourly.get("time") or []
    n = len(times)
    if n == 0:
        return []

    def _col(name: str) -> list[Any]:
        vals = hourly.get(name)
        if not vals:
            return [None] * n
        return list(vals) + [None] * max(0, n - len(vals))

    temps = _col("temperature_2m")
    humidities = _col("relative_humidity_2m")
    winds = _col("wind_speed_10m")
    gusts = _col("wind_gusts_10m")
    dirs = _col("wind_direction_10m")
    fls = _col("freezing_level_height")
    snows = _col("snowfall")
    rains = _col("rain")
    precips = _col("precipitation")
    snow_depths = _col("snow_depth")
    wcodes = _col("weather_code")
    clouds = _col("cloud_cover")
    visibilities = _col("visibility")
    radiations = _col("shortwave_radiation")

    elev = _safe_int(payload.get("elevation"))
    if elev is None:
        elev = destination.ridge_elev_m or destination.top_elev_m

    rows: list[dict[str, Any]] = []
    for i, t_str in enumerate(times):
        dt = datetime.fromisoformat(str(t_str)).replace(tzinfo=None)
        d = dt.date()
        if d not in target_dates:
            continue
        rows.append(
            {
                "local_date": d,
                "local_time": dt,
                "destination_id": destination.destination_id,
                "latitude": float(destination.latitude) if destination.latitude is not None else None,
                "longitude": float(destination.longitude) if destination.longitude is not None else None,
                "elevation_m": elev,
                "model": model,
                "temp_c": _safe_float(temps[i]),
                "rel_humidity_pct": _safe_int(humidities[i]),
                "wind_speed_kmh": _safe_float(winds[i]),
                "wind_gust_kmh": _safe_float(gusts[i]),
                "wind_dir_deg": _safe_int(dirs[i]),
                "freezing_level_m": _safe_int(fls[i]),
                "snowfall_cm": _safe_float(snows[i]),
                "rain_mm": _safe_float(rains[i]),
                "precipitation_mm": _safe_float(precips[i]),
                "snow_depth_m": _safe_float(snow_depths[i]),
                "weather_code": _safe_int(wcodes[i]),
                "cloud_cover_pct": _safe_int(clouds[i]),
                "visibility_m": _safe_float(visibilities[i]),
                "shortwave_rad_wm2": _safe_float(radiations[i]),
            }
        )
    return rows


def _iter_dates(start_date: date, end_date: date) -> list[date]:
    days = (end_date - start_date).days
    return [start_date + timedelta(days=offset) for offset in range(days + 1)]


def fetch_weather_range(
    client: PoliteHttpClient,
    registry: Registry,
    *,
    data_dir: Path,
    start_date: date,
    end_date: date,
    allow_collision_suffix: bool = False,
    today_alpine: date | None = None,
) -> WeatherSyncResult:
    """Fetch and write immutable daily hourly weather Parquet files for [start_date..end_date]."""
    if end_date < start_date:
        raise ValueError(f"end_date {end_date} is before start_date {start_date}")

    today_alpine = today_alpine or datetime.now(TZ_ALPINE).date()
    all_dates = _iter_dates(start_date, end_date)
    dates_skipped: list[str] = []
    dates_to_fetch: list[date] = []

    for d in all_dates:
        path = weather_hourly_path(data_dir, d)
        if path.exists() and not allow_collision_suffix:
            dates_skipped.append(d.isoformat())
        else:
            dates_to_fetch.append(d)

    if not dates_to_fetch:
        return WeatherSyncResult(dates_skipped=dates_skipped)

    destinations = [
        d for d in registry.destinations if d.latitude is not None and d.longitude is not None
    ]
    if not destinations:
        return WeatherSyncResult(
            dates_skipped=dates_skipped,
            errors=["No destinations in registry have latitude/longitude configured."],
        )

    fetch_start = min(dates_to_fetch)
    fetch_end = max(dates_to_fetch)
    base_url, hourly_vars, model = _select_endpoint(
        fetch_start, fetch_end, today_alpine=today_alpine
    )

    rows_by_date: dict[date, list[dict[str, Any]]] = {d: [] for d in dates_to_fetch}
    target_set = set(dates_to_fetch)
    errors: list[str] = []

    for dest in destinations:
        params: dict[str, str] = {
            "latitude": str(dest.latitude),
            "longitude": str(dest.longitude),
            "start_date": fetch_start.isoformat(),
            "end_date": fetch_end.isoformat(),
            "hourly": hourly_vars,
            "wind_speed_unit": "kmh",
            "timezone": "Europe/Zurich",
        }
        elev = dest.ridge_elev_m or dest.top_elev_m
        if elev is not None:
            params["elevation"] = str(elev)

        url = f"{base_url}?{urlencode(params)}"
        try:
            payload = client.get_json(url)
            parsed_rows = parse_open_meteo_response(
                payload,
                dest,
                model=model,
                target_dates=target_set,
            )
            for row in parsed_rows:
                rows_by_date[row["local_date"]].append(row)
        except Exception as exc:  # noqa: BLE001 — isolate per-destination failure
            msg = f"{dest.destination_id}: {exc}"
            logger.error("Open-Meteo fetch failed for %s", msg)
            errors.append(msg)

    dates_written: list[str] = []
    files_written: list[Path] = []
    rows_written = 0

    for d in dates_to_fetch:
        day_rows = rows_by_date[d]
        if not day_rows:
            continue
        df = build_dataframe(day_rows, WEATHER_HOURLY_SCHEMA).sort(
            ["destination_id", "local_time"]
        )
        out_path = weather_hourly_path(data_dir, d)
        written = write_immutable_parquet(
            df,
            out_path,
            allow_collision_suffix=allow_collision_suffix,
        )
        dates_written.append(d.isoformat())
        files_written.append(written)
        rows_written += df.height

    return WeatherSyncResult(
        dates_written=dates_written,
        dates_skipped=dates_skipped,
        files_written=files_written,
        rows_written=rows_written,
        errors=errors,
    )
