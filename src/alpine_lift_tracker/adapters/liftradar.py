"""Tier B adapter for LiftRadar (https://liftradar.eu) index & history JSON feeds.

Attribution (CC BY 4.0): LiftRadar (https://liftradar.eu).
Uses conditional GET (ETag / If-None-Match) per LiftRadar API guidelines.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import polars as pl

from alpine_lift_tracker.http_client import PoliteHttpClient
from alpine_lift_tracker.registry import Registry
from alpine_lift_tracker.schema import DAILY_RESORT_METRICS_SCHEMA, build_dataframe
from alpine_lift_tracker.storage import liftradar_metrics_path, write_immutable_parquet

logger = logging.getLogger(__name__)

LIFTRADAR_BASE_URL = "https://liftradar.eu"

LIFTRADAR_RUN_HISTORY_SCHEMA: dict[str, pl.DataType] = {
    "country": pl.String,
    "resort_id": pl.String,
    "time": pl.String,
    "status": pl.String,
    "lifts_open": pl.Int32,
    "lifts_total": pl.Int32,
    "slopes_open": pl.Int32,
    "slopes_total": pl.Int32,
    "slopes_open_km": pl.Float64,
    "mountain_cm": pl.Int32,
    "valley_cm": pl.Int32,
    "fresh_cm": pl.Int32,
}

LIFTRADAR_LIFT_HISTORY_SCHEMA: dict[str, pl.DataType] = {
    "country": pl.String,
    "resort_id": pl.String,
    "time": pl.String,
    "lift_id": pl.String,
    "lift_ref": pl.String,
    "lift_name": pl.String,
    "lift_type": pl.String,
    "status": pl.String,
}


@dataclass(frozen=True)
class LiftRadarSyncResult:
    index_status_code: int | None = None
    index_resorts_total: int = 0
    metrics_rows: int = 0
    metrics_file: Path | None = None
    run_history_files: list[Path] = field(default_factory=list)
    run_history_rows: int = 0
    lift_history_files: list[Path] = field(default_factory=list)
    lift_history_rows: int = 0
    error: str | None = None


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


def parse_liftradar_metrics(
    index_payload: dict[str, Any],
    liftradar_id_to_sector_ids: dict[str, list[str]],
    *,
    local_date: date,
) -> pl.DataFrame:
    """Convert matched LiftRadar index.json entries into DAILY_RESORT_METRICS_SCHEMA."""
    rows: list[dict[str, Any]] = []
    for entry in index_payload.get("resorts") or []:
        country = str(entry.get("country") or "").lower()
        rid = str(entry.get("id") or "")
        key = f"{country}/{rid}"
        sector_ids = liftradar_id_to_sector_ids.get(key)
        if not sector_ids:
            continue

        lifts = entry.get("lifts") or {}
        slopes = entry.get("slopes") or {}
        snow = entry.get("snow") or {}
        avalanche = entry.get("avalanche") or {}
        danger_level = _safe_int(avalanche.get("danger_level"))

        for sector_id in sector_ids:
            rows.append(
                {
                    "local_date": local_date,
                    "sector_id": sector_id,
                    "lifts_open": _safe_int(lifts.get("open")),
                    "lifts_total": _safe_int(lifts.get("total")),
                    "pistes_open_km": _safe_float(slopes.get("open_km")),
                    "pistes_total_km": _safe_float(slopes.get("total_km")),
                    "valley_runs_open": None,
                    "valley_runs_total": None,
                    "valley_run_status": None,
                    "snow_base_cm": _safe_int(snow.get("valley_cm")),
                    "snow_mountain_cm": _safe_int(snow.get("mountain_cm")),
                    "fresh_snow_24h_cm": _safe_int(snow.get("fresh_cm")),
                    "avalanche_level": danger_level,
                    "ridge_wind_max_kmh": None,
                    "ridge_gust_max_kmh": None,
                    "wind_dir_deg": None,
                    "temp_top_c": None,
                    "freezing_level_m": None,
                }
            )
    return build_dataframe(rows, DAILY_RESORT_METRICS_SCHEMA)


def parse_liftradar_run_history(payload: dict[str, Any]) -> pl.DataFrame:
    """Expand parallel arrays in ``history/{country}/{id}.json`` into a typed DataFrame."""
    country = str(payload.get("country") or "").lower()
    rid = str(payload.get("id") or "")
    runs = payload.get("runs") or {}
    times = runs.get("time") or []
    n = len(times)
    if n == 0:
        return build_dataframe([], LIFTRADAR_RUN_HISTORY_SCHEMA)

    def _col(name: str) -> list[Any]:
        vals = runs.get(name)
        if not vals:
            return [None] * n
        return list(vals) + [None] * max(0, n - len(vals))

    rows = [
        {
            "country": country,
            "resort_id": rid,
            "time": times[i],
            "status": _col("status")[i],
            "lifts_open": _safe_int(_col("lifts_open")[i]),
            "lifts_total": _safe_int(_col("lifts_total")[i]),
            "slopes_open": _safe_int(_col("slopes_open")[i]),
            "slopes_total": _safe_int(_col("slopes_total")[i]),
            "slopes_open_km": _safe_float(_col("slopes_open_km")[i]),
            "mountain_cm": _safe_int(_col("mountain_cm")[i]),
            "valley_cm": _safe_int(_col("valley_cm")[i]),
            "fresh_cm": _safe_int(_col("fresh_cm")[i]),
        }
        for i in range(n)
    ]
    return build_dataframe(rows, LIFTRADAR_RUN_HISTORY_SCHEMA)


def parse_liftradar_lift_history(payload: dict[str, Any]) -> pl.DataFrame:
    """Flatten ``history/{country}/{id}.lifts.json`` lift metadata & status change events."""
    country = str(payload.get("country") or "").lower()
    rid = str(payload.get("id") or "")
    lifts_meta: dict[str, dict[str, Any]] = {}
    for lift in payload.get("lifts") or []:
        lid = lift.get("id")
        if lid:
            lifts_meta[str(lid)] = lift

    changes = payload.get("changes") or {}
    times = changes.get("time") or []
    lift_ids = changes.get("lift") or []
    statuses = changes.get("status") or []
    n = min(len(times), len(lift_ids), len(statuses))
    if n == 0:
        return build_dataframe([], LIFTRADAR_LIFT_HISTORY_SCHEMA)

    rows = []
    for i in range(n):
        lid = str(lift_ids[i])
        meta = lifts_meta.get(lid, {})
        rows.append(
            {
                "country": country,
                "resort_id": rid,
                "time": times[i],
                "lift_id": lid,
                "lift_ref": str(meta["ref"]) if meta.get("ref") is not None else None,
                "lift_name": meta.get("name"),
                "lift_type": meta.get("type"),
                "status": statuses[i],
            }
        )
    return build_dataframe(rows, LIFTRADAR_LIFT_HISTORY_SCHEMA)


def _load_or_fetch_index(
    client: PoliteHttpClient,
    cache_dir: Path,
) -> tuple[int, dict[str, Any]]:
    index_url = f"{LIFTRADAR_BASE_URL}/json/index.json"
    cached_body = cache_dir / "liftradar" / "index.json"

    # If local body is missing, do an unconditional GET so we can populate cache.
    if not cached_body.exists():
        resp = client.get(index_url)
        resp.raise_for_status()
        data = resp.json()
        cached_body.parent.mkdir(parents=True, exist_ok=True)
        cached_body.write_text(resp.text, encoding="utf-8")
        etag = resp.headers.get("etag")
        if etag:
            client._etag_cache[index_url] = {"etag": etag}
            client._save_etag_cache()
        return resp.status_code, data

    status_code, resp = client.get_conditional(index_url)
    if status_code == 304:
        return 304, json.loads(cached_body.read_text(encoding="utf-8"))

    assert resp is not None
    resp.raise_for_status()
    cached_body.parent.mkdir(parents=True, exist_ok=True)
    cached_body.write_text(resp.text, encoding="utf-8")
    return status_code, resp.json()


def sync_liftradar(
    client: PoliteHttpClient,
    registry: Registry,
    *,
    data_dir: Path,
    cache_dir: Path,
    local_date: date,
    poll_slot: str,
    strict_immutable: bool = False,
) -> LiftRadarSyncResult:
    """Sync LiftRadar index metrics plus rolling run & lift-level history for tracked sectors."""
    liftradar_id_to_sector_ids: dict[str, list[str]] = {}
    for s in registry.sectors:
        if s.liftradar_id:
            norm_id = s.liftradar_id.strip().lower()
            liftradar_id_to_sector_ids.setdefault(norm_id, []).append(s.sector_id)

    try:
        index_status, index_payload = _load_or_fetch_index(client, cache_dir)
        resorts_list = index_payload.get("resorts") or []
        index_by_key = {
            f"{str(r.get('country') or '').lower()}/{str(r.get('id') or '')}": r
            for r in resorts_list
        }

        metrics_df = parse_liftradar_metrics(
            index_payload,
            liftradar_id_to_sector_ids,
            local_date=local_date,
        )
        metrics_file: Path | None = None
        if not metrics_df.is_empty():
            target = liftradar_metrics_path(data_dir, local_date, poll_slot)
            if index_status != 304 or not target.exists():
                metrics_file = write_immutable_parquet(
                    metrics_df,
                    target,
                    allow_collision_suffix=not strict_immutable,
                )

        run_history_files: list[Path] = []
        run_history_rows = 0
        lift_history_files: list[Path] = []
        lift_history_rows = 0

        history_dir = data_dir / "liftradar" / "history" / local_date.isoformat()

        for lr_key in sorted(liftradar_id_to_sector_ids.keys()):
            if "/" not in lr_key:
                continue
            country, rid = lr_key.split("/", 1)
            runs_target = history_dir / f"{country}_{rid}_runs.parquet"
            if not runs_target.exists():
                runs_url = f"{LIFTRADAR_BASE_URL}/history/{country}/{rid}.json"
                resp = client.get(runs_url)
                if resp.status_code == 200:
                    runs_df = parse_liftradar_run_history(resp.json())
                    if not runs_df.is_empty():
                        written = write_immutable_parquet(
                            runs_df,
                            runs_target,
                            allow_collision_suffix=False,
                        )
                        run_history_files.append(written)
                        run_history_rows += runs_df.height
                elif resp.status_code != 404:
                    logger.warning("LiftRadar runs history HTTP %d for %s", resp.status_code, lr_key)

            entry = index_by_key.get(lr_key) or {}
            if entry.get("lift_history"):
                lifts_target = history_dir / f"{country}_{rid}_lifts.parquet"
                if not lifts_target.exists():
                    lifts_url = f"{LIFTRADAR_BASE_URL}/{entry['lift_history'].lstrip('/')}"
                    resp = client.get(lifts_url)
                    if resp.status_code == 200:
                        lifts_df = parse_liftradar_lift_history(resp.json())
                        if not lifts_df.is_empty():
                            written = write_immutable_parquet(
                                lifts_df,
                                lifts_target,
                                allow_collision_suffix=False,
                            )
                            lift_history_files.append(written)
                            lift_history_rows += lifts_df.height
                    elif resp.status_code != 404:
                        logger.warning(
                            "LiftRadar lift history HTTP %d for %s",
                            resp.status_code,
                            lr_key,
                        )

        return LiftRadarSyncResult(
            index_status_code=index_status,
            index_resorts_total=len(resorts_list),
            metrics_rows=metrics_df.height,
            metrics_file=metrics_file,
            run_history_files=run_history_files,
            run_history_rows=run_history_rows,
            lift_history_files=lift_history_files,
            lift_history_rows=lift_history_rows,
        )
    except Exception as exc:  # noqa: BLE001
        logger.error("LiftRadar sync failed: %s", exc)
        return LiftRadarSyncResult(error=str(exc))
