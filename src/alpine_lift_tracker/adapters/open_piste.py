"""Tier B adapter for open-piste (https://open-piste.raed.dev) daily R2 Parquet exports.

Attribution (CC BY 4.0): open-piste (https://open-piste.raed.dev), original data from
Lumiplan resort bulletins.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

import polars as pl

from alpine_lift_tracker.http_client import PoliteHttpClient
from alpine_lift_tracker.registry import Registry
from alpine_lift_tracker.schema import (
    DAILY_STATUS_SNAPSHOTS_SCHEMA,
    ENTITIES_SCHEMA,
    build_dataframe,
)
from alpine_lift_tracker.storage import snapshot_path, write_immutable_parquet

logger = logging.getLogger(__name__)

R2_BASE_URL = "https://pub-97642627f73e48d389691a5634ec1971.r2.dev/snapshots"
OPEN_PISTE_TABLES = ("lifts", "pistes", "weather", "resorts")

OPEN_PISTE_STATUS_MAP: dict[str, str] = {
    "open": "open",
    "scheduled": "scheduled",
    "delayed": "scheduled",
    "on_hold": "wind_hold",
    "closed": "closed",
    "out_of_period": "closed",
    "unknown": "unknown",
}

_GROOMED_TRUE = frozenset(
    {
        "groomed",
        "groomed_morning",
        "groomed_evening",
        "groomed_48h",
        "partially_groomed",
    }
)

_LIFT_TYPE_MAP: dict[str, str] = {
    "gondola": "gondola",
    "detachable_chairlift": "chairlift",
    "chairlift": "chairlift",
    "surface_lift": "drag",
    "magic_carpet": "carpet",
    "funicular": "funicular",
    "cable_car": "tram",
    "train": "funicular",
    "elevator": "gondola",
}


@dataclass(frozen=True)
class OpenPisteSyncResult:
    export_date: str | None = None
    snapshot_file: Path | None = None
    skipped_existing: bool = False
    lifts_rows: int = 0
    pistes_rows: int = 0
    resorts_matched: int = 0
    entities_df: pl.DataFrame | None = None
    error: str | None = None


def _normalize_status(raw_status: Any) -> str:
    raw = str(raw_status or "").strip().lower()
    return OPEN_PISTE_STATUS_MAP.get(raw, "unknown")


def _normalize_groomed(grooming: Any) -> bool | None:
    if grooming is None:
        return None
    val = str(grooming).strip().lower()
    if val in _GROOMED_TRUE:
        return True
    if val == "not_groomed":
        return False
    return None


def _parse_utc_datetime(value: Any, fallback_utc: datetime) -> datetime:
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(timezone.utc).replace(tzinfo=None)
        return value
    if isinstance(value, str) and value.strip():
        try:
            dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
            if dt.tzinfo is not None:
                dt = dt.astimezone(timezone.utc)
            return dt.replace(tzinfo=None)
        except ValueError:
            pass
    return fallback_utc.replace(tzinfo=None)


def _slugify_entity_name(name: str) -> str:
    cleaned = "".join(ch.lower() if ch.isalnum() else "_" for ch in name.strip())
    return "_".join(part for part in cleaned.split("_") if part) or "unnamed"


def _download_table_cached(
    client: PoliteHttpClient,
    export_date: str,
    table: str,
    cache_dir: Path,
) -> Path:
    yyyy, mm, dd = export_date.split("-")
    dest = cache_dir / "open_piste" / export_date / f"{table}.parquet"
    if dest.exists():
        return dest

    url = f"{R2_BASE_URL}/{yyyy}/{mm}/{dd}/{table}.parquet"
    resp = client.get(url)
    resp.raise_for_status()
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".parquet.tmp")
    tmp.write_bytes(resp.content)
    tmp.replace(dest)
    return dest


def normalize_open_piste_tables(
    lifts_df: pl.DataFrame,
    pistes_df: pl.DataFrame,
    *,
    slug_to_sector_id: dict[str, str],
    export_date: date,
    entity_tags: dict[str, Any] | None = None,
    fallback_utc: datetime | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame, int, int, int]:
    """Normalize open-piste lifts & pistes Parquet tables for tracked sectors."""
    entity_tags = entity_tags or {}
    fallback_utc = fallback_utc or datetime.now(timezone.utc)

    entity_rows: list[dict[str, Any]] = []
    snapshot_rows: list[dict[str, Any]] = []
    seen_entity_ids: set[str] = set()
    matched_sectors: set[str] = set()
    lifts_count = 0
    pistes_count = 0

    target_slugs = set(slug_to_sector_id.keys())

    # Identify slug column defensively (expected: 'resort_slug')
    if not lifts_df.is_empty():
        slug_col = "resort_slug" if "resort_slug" in lifts_df.columns else "slug"
        filtered_lifts = lifts_df.filter(pl.col(slug_col).is_in(target_slugs))
        for row in filtered_lifts.iter_rows(named=True):
            slug = str(row[slug_col])
            sector_id = slug_to_sector_id[slug]
            matched_sectors.add(sector_id)
            name = str(row.get("name") or "unknown").strip()
            sector_part = str(row.get("sector") or "").strip()
            id_key = _slugify_entity_name(f"{sector_part}_{name}" if sector_part else name)
            entity_id = f"{sector_id}:L_{id_key}"

            raw_status = str(row.get("status") or "unknown")
            norm_status = _normalize_status(raw_status)
            note = "on_hold" if raw_status.strip().lower() == "on_hold" else None
            if raw_status.strip().lower() == "delayed":
                note = "delayed"

            raw_type = str(row.get("lift_type") or row.get("type") or "").strip().lower()
            subtype = _LIFT_TYPE_MAP.get(raw_type, "unknown")

            if entity_id not in seen_entity_ids:
                seen_entity_ids.add(entity_id)
                tag = entity_tags.get(entity_id)
                entity_rows.append(
                    {
                        "entity_id": entity_id,
                        "sector_id": sector_id,
                        "entity_type": "lift",
                        "name": name,
                        "official_number_ref": None,
                        "subtype": subtype,
                        "is_valley_run": bool(getattr(tag, "is_valley_run", False) or False),
                        "is_connector": bool(getattr(tag, "is_connector", False) or False),
                        "is_highpoint": bool(getattr(tag, "is_highpoint", False) or False),
                        "bottom_elev_m": None,
                        "top_elev_m": None,
                        "length_m": None,
                        "scheduled_open_time": row.get("opening_time"),
                        "scheduled_close_time": row.get("closing_time"),
                    }
                )

            snapshot_rows.append(
                {
                    "snapshot_utc": _parse_utc_datetime(
                        row.get("scraped_at") or row.get("updated_at"), fallback_utc
                    ),
                    "local_date": export_date,
                    "poll_slot": "open_piste",
                    "sector_id": sector_id,
                    "entity_id": entity_id,
                    "entity_type": "lift",
                    "raw_status": raw_status,
                    "normalized_status": norm_status,
                    "groomed": None,
                    "note_or_reason": note,
                }
            )
            lifts_count += 1

    if not pistes_df.is_empty():
        slug_col = "resort_slug" if "resort_slug" in pistes_df.columns else "slug"
        filtered_pistes = pistes_df.filter(pl.col(slug_col).is_in(target_slugs))
        if "activity_type" in filtered_pistes.columns:
            # Keep alpine downhill runs (and null activity_type if omitted upstream).
            filtered_pistes = filtered_pistes.filter(
                pl.col("activity_type").is_null()
                | (pl.col("activity_type").str.to_lowercase() == "downhill")
            )

        for row in filtered_pistes.iter_rows(named=True):
            slug = str(row[slug_col])
            sector_id = slug_to_sector_id[slug]
            matched_sectors.add(sector_id)
            name = str(row.get("name") or "unknown").strip()
            sector_part = str(row.get("sector") or "").strip()
            id_key = _slugify_entity_name(f"{sector_part}_{name}" if sector_part else name)
            entity_id = f"{sector_id}:P_{id_key}"

            raw_status = str(row.get("status") or "unknown")
            norm_status = _normalize_status(raw_status)
            grooming_raw = row.get("grooming")
            groomed = _normalize_groomed(grooming_raw)
            note = str(grooming_raw).strip() if grooming_raw else None

            diff = str(row.get("difficulty") or "").strip().lower()
            subtype = diff if diff in {"green", "blue", "red", "black"} else "unknown"

            if entity_id not in seen_entity_ids:
                seen_entity_ids.add(entity_id)
                tag = entity_tags.get(entity_id)
                entity_rows.append(
                    {
                        "entity_id": entity_id,
                        "sector_id": sector_id,
                        "entity_type": "piste",
                        "name": name,
                        "official_number_ref": None,
                        "subtype": subtype,
                        "is_valley_run": bool(getattr(tag, "is_valley_run", False) or False),
                        "is_connector": bool(getattr(tag, "is_connector", False) or False),
                        "is_highpoint": bool(getattr(tag, "is_highpoint", False) or False),
                        "bottom_elev_m": None,
                        "top_elev_m": None,
                        "length_m": None,
                        "scheduled_open_time": row.get("opening_time"),
                        "scheduled_close_time": row.get("closing_time"),
                    }
                )

            snapshot_rows.append(
                {
                    "snapshot_utc": _parse_utc_datetime(
                        row.get("scraped_at") or row.get("updated_at"), fallback_utc
                    ),
                    "local_date": export_date,
                    "poll_slot": "open_piste",
                    "sector_id": sector_id,
                    "entity_id": entity_id,
                    "entity_type": "piste",
                    "raw_status": raw_status,
                    "normalized_status": norm_status,
                    "groomed": groomed,
                    "note_or_reason": note,
                }
            )
            pistes_count += 1

    return (
        build_dataframe(entity_rows, ENTITIES_SCHEMA),
        build_dataframe(snapshot_rows, DAILY_STATUS_SNAPSHOTS_SCHEMA),
        lifts_count,
        pistes_count,
        len(matched_sectors),
    )


def sync_open_piste(
    client: PoliteHttpClient,
    registry: Registry,
    *,
    data_dir: Path,
    cache_dir: Path,
    target_date: str | None = None,
) -> OpenPisteSyncResult:
    """Download the latest verified open-piste daily Parquet export and normalize tracked resorts."""
    open_piste_sectors = registry.sectors_for_provider("open_piste")
    if not open_piste_sectors:
        return OpenPisteSyncResult()

    slug_to_sector_id = {
        s.endpoint_slug_or_url.strip(): s.sector_id for s in open_piste_sectors
    }

    try:
        index_data = client.get_json(f"{R2_BASE_URL}/index.json")
        dates = index_data.get("dates") or []
        if not dates:
            return OpenPisteSyncResult(error="open-piste index.json returned no dates")

        export_date_str = target_date or str(dates[0]["date"])
        yyyy, mm, dd = export_date_str.split("-")
        success_url = f"{R2_BASE_URL}/{yyyy}/{mm}/{dd}/_SUCCESS"
        if not client.head_ok(success_url):
            return OpenPisteSyncResult(
                export_date=export_date_str,
                error=f"_SUCCESS marker missing at {success_url}",
            )

        export_date = date.fromisoformat(export_date_str)
        out_path = snapshot_path(data_dir, export_date, "open_piste")

        # Never duplicate or overwrite an already-ingested open-piste export date.
        if out_path.exists():
            existing = pl.read_parquet(out_path)
            lifts_rows = existing.filter(pl.col("entity_type") == "lift").height
            pistes_rows = existing.filter(pl.col("entity_type") == "piste").height
            resorts_matched = existing["sector_id"].n_unique() if not existing.is_empty() else 0
            return OpenPisteSyncResult(
                export_date=export_date_str,
                snapshot_file=out_path,
                skipped_existing=True,
                lifts_rows=lifts_rows,
                pistes_rows=pistes_rows,
                resorts_matched=resorts_matched,
            )

        lifts_file = _download_table_cached(client, export_date_str, "lifts", cache_dir)
        pistes_file = _download_table_cached(client, export_date_str, "pistes", cache_dir)
        # Also cache weather & resorts locally (gitignored) for future Phase 4 enrichment.
        for extra in ("weather", "resorts"):
            try:
                _download_table_cached(client, export_date_str, extra, cache_dir)
            except Exception as exc:  # noqa: BLE001
                logger.warning("Optional open-piste table %s skipped: %s", extra, exc)

        lifts_df = pl.read_parquet(lifts_file)
        pistes_df = pl.read_parquet(pistes_file)

        entities_df, snapshots_df, lifts_count, pistes_count, resorts_matched = (
            normalize_open_piste_tables(
                lifts_df,
                pistes_df,
                slug_to_sector_id=slug_to_sector_id,
                export_date=export_date,
                entity_tags=registry.entity_tags,
            )
        )

        written_path = write_immutable_parquet(
            snapshots_df,
            out_path,
            allow_collision_suffix=False,
        )

        return OpenPisteSyncResult(
            export_date=export_date_str,
            snapshot_file=written_path,
            skipped_existing=False,
            lifts_rows=lifts_count,
            pistes_rows=pistes_count,
            resorts_matched=resorts_matched,
            entities_df=entities_df,
        )
    except Exception as exc:  # noqa: BLE001
        logger.error("open-piste sync failed: %s", exc)
        return OpenPisteSyncResult(error=str(exc))
