"""Normalized Section 3 Polars schemas and enum validators."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

import polars as pl

VALID_PASS_TYPES = frozenset({"linked", "valley_pass"})
VALID_PROVIDERS = frozenset(
    {
        "intermaps",
        "open_piste",
        "infosnow",
        "myswitzerland",
        "opendatahub",
        "lumiplan",
        "custom",
    }
)
VALID_PRIORITY_TIERS = frozenset({"core", "secondary"})
VALID_ENTITY_TYPES = frozenset({"lift", "piste"})
VALID_POLL_SLOTS = frozenset(
    {
        "morning_1000",
        "midday_1230",
        "afternoon_1500",
        "open_piste",
        "manual",
    }
)
VALID_NORMALIZED_STATUSES = frozenset(
    {
        "open",
        "closed",
        "wind_hold",
        "scheduled",
        "preparation",
        "unknown",
    }
)
VALID_VALLEY_RUN_STATUSES = frozenset({"open", "partial", "closed"})

DESTINATIONS_SCHEMA: dict[str, pl.DataType] = {
    "destination_id": pl.String,
    "name": pl.String,
    "country": pl.String,
    "region": pl.String,
    "total_piste_km_claimed": pl.Float64,
    "base_elev_m": pl.Int32,
    "top_elev_m": pl.Int32,
    "pass_type": pl.String,
    "airport_hub": pl.String,
}

SECTORS_SCHEMA: dict[str, pl.DataType] = {
    "sector_id": pl.String,
    "destination_id": pl.String,
    "sector_name": pl.String,
    "provider": pl.String,
    "endpoint_slug_or_url": pl.String,
    "skiresort_com_slug": pl.String,
    "liftradar_id": pl.String,
    "priority_tier": pl.String,
}

ENTITIES_SCHEMA: dict[str, pl.DataType] = {
    "entity_id": pl.String,
    "sector_id": pl.String,
    "entity_type": pl.String,
    "name": pl.String,
    "official_number_ref": pl.String,
    "subtype": pl.String,
    "is_valley_run": pl.Boolean,
    "is_connector": pl.Boolean,
    "is_highpoint": pl.Boolean,
    "bottom_elev_m": pl.Int32,
    "top_elev_m": pl.Int32,
    "length_m": pl.Int32,
    "scheduled_open_time": pl.String,
    "scheduled_close_time": pl.String,
}

DAILY_STATUS_SNAPSHOTS_SCHEMA: dict[str, pl.DataType] = {
    "snapshot_utc": pl.Datetime("us"),
    "local_date": pl.Date,
    "poll_slot": pl.String,
    "sector_id": pl.String,
    "entity_id": pl.String,
    "entity_type": pl.String,
    "raw_status": pl.String,
    "normalized_status": pl.String,
    "groomed": pl.Boolean,
    "note_or_reason": pl.String,
}

DAILY_RESORT_METRICS_SCHEMA: dict[str, pl.DataType] = {
    "local_date": pl.Date,
    "sector_id": pl.String,
    "lifts_open": pl.Int32,
    "lifts_total": pl.Int32,
    "pistes_open_km": pl.Float64,
    "pistes_total_km": pl.Float64,
    "valley_runs_open": pl.Int32,
    "valley_runs_total": pl.Int32,
    "valley_run_status": pl.String,
    "snow_base_cm": pl.Int32,
    "snow_mountain_cm": pl.Int32,
    "fresh_snow_24h_cm": pl.Int32,
    "avalanche_level": pl.Int16,
    "ridge_wind_max_kmh": pl.Float64,
    "ridge_gust_max_kmh": pl.Float64,
    "wind_dir_deg": pl.Int32,
    "temp_top_c": pl.Float64,
    "freezing_level_m": pl.Int32,
}

WEATHER_HOURLY_SCHEMA: dict[str, pl.DataType] = {
    "local_date": pl.Date,
    "local_time": pl.Datetime("us"),
    "destination_id": pl.String,
    "latitude": pl.Float64,
    "longitude": pl.Float64,
    "elevation_m": pl.Int32,
    "model": pl.String,
    "temp_c": pl.Float64,
    "rel_humidity_pct": pl.Int32,
    "wind_speed_kmh": pl.Float64,
    "wind_gust_kmh": pl.Float64,
    "wind_dir_deg": pl.Int32,
    "freezing_level_m": pl.Int32,
    "snowfall_cm": pl.Float64,
    "rain_mm": pl.Float64,
    "precipitation_mm": pl.Float64,
    "snow_depth_m": pl.Float64,
    "weather_code": pl.Int16,
    "cloud_cover_pct": pl.Int32,
    "visibility_m": pl.Float64,
    "shortwave_rad_wm2": pl.Float64,
}


def build_dataframe(
    rows: Sequence[Mapping[str, Any]],
    schema: Mapping[str, pl.DataType],
) -> pl.DataFrame:
    """Build a Polars DataFrame guaranteed to match the exact schema column order and dtypes."""
    columns = list(schema.keys())
    if not rows:
        return pl.DataFrame(schema=dict(schema))

    normalized = [{col: row.get(col) for col in columns} for row in rows]
    return pl.DataFrame(normalized, schema=dict(schema), strict=False)


def validate_snapshots_df(df: pl.DataFrame) -> None:
    """Validate that a snapshot DataFrame adheres to the canonical schema and enum sets."""
    expected_cols = list(DAILY_STATUS_SNAPSHOTS_SCHEMA.keys())
    if df.columns != expected_cols:
        raise ValueError(
            f"Snapshot columns mismatch. Expected {expected_cols}, got {df.columns}"
        )

    if df.is_empty():
        return

    bad_types = set(df["entity_type"].drop_nulls().unique().to_list()) - VALID_ENTITY_TYPES
    if bad_types:
        raise ValueError(f"Invalid entity_type values: {sorted(bad_types)}")

    bad_statuses = (
        set(df["normalized_status"].drop_nulls().unique().to_list())
        - VALID_NORMALIZED_STATUSES
    )
    if bad_statuses:
        raise ValueError(f"Invalid normalized_status values: {sorted(bad_statuses)}")

    bad_slots = set(df["poll_slot"].drop_nulls().unique().to_list()) - VALID_POLL_SLOTS
    if bad_slots:
        raise ValueError(f"Invalid poll_slot values: {sorted(bad_slots)}")
