"""Reusable Tier C adapter for Intermaps (winter.intermaps.com) live XHR JSON feeds.

Verified live endpoints:
- Single-segment slug: ``skiarlberg`` -> ``https://winter.intermaps.com/skiarlberg/data?lang=en``
  (302 redirects to ``https://skiarlberg.intermaps.com/skiarlberg/data?lang=en``)
- Channel-scoped slug: ``davos/swiss`` -> ``https://winter.intermaps.com/davos/data?lang=en&channel=swiss``
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Mapping
from urllib.parse import urlparse

import polars as pl

from alpine_lift_tracker.http_client import PoliteHttpClient
from alpine_lift_tracker.registry import EntityTag, Sector
from alpine_lift_tracker.schema import (
    DAILY_STATUS_SNAPSHOTS_SCHEMA,
    ENTITIES_SCHEMA,
    build_dataframe,
)

logger = logging.getLogger(__name__)

# Verified status mapping from Intermaps map.*.js modeColors dictionary.
INTERMAPS_STATUS_MAP: dict[str, str] = {
    "open": "open",
    "open_groomed": "open",
    "open_ungroomed": "open",
    "open_waitingtimes": "open",
    "partially_open": "open",
    "in_preparation": "preparation",
    "closed_atmos": "wind_hold",
    "closed": "closed",
    "closed_avalanche": "closed",
    "closed_outoforder": "closed",
    "unknown": "unknown",
}

# Explicit status codes worth preserving in note_or_reason when no warning message exists.
_STATUS_REASON_TAGS: dict[str, str] = {
    "partially_open": "partially_open",
    "closed_atmos": "closed_atmos (weather/wind)",
    "closed_avalanche": "closed_avalanche",
    "closed_outoforder": "closed_outoforder",
}

# Verified slope difficulty IDs from Intermaps JS (getDifficultyColor).
_DIFFICULTY_ID_MAP: dict[int, str] = {
    2614: "blue",
    2615: "red",
    2616: "black",
    2617: "ski_route",
    2630: "black",
    2631: "black",
}

_DIFFICULTY_TEXT_MAP: dict[str, str] = {
    "easy": "blue",
    "blue": "blue",
    "green": "green",
    "medium": "red",
    "intermediate": "red",
    "red": "red",
    "difficult": "black",
    "hard": "black",
    "black": "black",
    "skiroute": "ski_route",
    "ski_route": "ski_route",
    "ski route": "ski_route",
}


@dataclass(frozen=True)
class IntermapsResult:
    sector_id: str
    entities_df: pl.DataFrame
    snapshots_df: pl.DataFrame
    lifts_total: int = 0
    lifts_open: int = 0
    pistes_total: int = 0
    pistes_open: int = 0
    last_update: str | None = None
    error: str | None = None


def build_intermaps_data_url(endpoint_slug_or_url: str, lang: str = "en") -> str:
    """Build the live Intermaps XHR JSON URL from a resort slug or URL."""
    raw = endpoint_slug_or_url.strip()
    if raw.startswith(("http://", "https://")):
        parsed = urlparse(raw)
        if parsed.path.rstrip("/").endswith("/data") or "channel=" in parsed.query:
            return raw
        parts = [p for p in parsed.path.strip("/").split("/") if p]
        base = f"{parsed.scheme}://{parsed.netloc}"
        if len(parts) == 1:
            return f"{base}/{parts[0]}/data?lang={lang}"
        if len(parts) >= 2:
            return f"{base}/{parts[0]}/data?lang={lang}&channel={parts[1]}"
        return raw

    parts = [p for p in raw.strip("/").split("/") if p]
    if not parts:
        raise ValueError(f"Invalid Intermaps slug: {endpoint_slug_or_url!r}")
    if len(parts) == 1:
        return f"https://winter.intermaps.com/{parts[0]}/data?lang={lang}"
    return f"https://winter.intermaps.com/{parts[0]}/data?lang={lang}&channel={parts[1]}"


def normalize_intermaps_status(
    raw_status: str | None,
    warning_messages: list[Any] | None = None,
) -> tuple[str, bool | None, str | None]:
    """Normalize an Intermaps raw status code into `(normalized_status, groomed, note_or_reason)`."""
    raw = (raw_status or "").strip().lower()
    normalized = INTERMAPS_STATUS_MAP.get(raw, "unknown")

    groomed: bool | None = None
    if raw == "open_groomed":
        groomed = True
    elif raw == "open_ungroomed":
        groomed = False

    notes: list[str] = []
    if raw in _STATUS_REASON_TAGS:
        notes.append(_STATUS_REASON_TAGS[raw])

    for msg in warning_messages or []:
        if isinstance(msg, str) and msg.strip():
            notes.append(msg.strip())
        elif isinstance(msg, dict):
            text = msg.get("text") or msg.get("message") or msg.get("title")
            if text and str(text).strip():
                notes.append(str(text).strip())

    note_or_reason = "; ".join(notes) if notes else None
    return normalized, groomed, note_or_reason


def _safe_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(round(float(value)))
    except (ValueError, TypeError):
        return None


def _map_lift_subtype(subtitle: str | None) -> str:
    text = (subtitle or "").lower()
    if any(k in text for k in ("gondola", "funitel", "3s", "2s", "cabin", "eub", "mgd")):
        return "gondola"
    if any(k in text for k in ("tram", "cable car", "aerial", "pendelbahn", "pb")):
        return "tram"
    if any(k in text for k in ("funicular", "standseilbahn")):
        return "funicular"
    if any(k in text for k in ("chair", "sessel")):
        return "chairlift"
    if any(k in text for k in ("carpet", "förderband", "magic", "conveyor")):
        return "carpet"
    if any(
        k in text
        for k in ("drag", "t-bar", "button", "platter", "schlepplift", "surface", "practice", "tow")
    ):
        return "drag"
    return "unknown"


def _map_piste_subtype(item: Mapping[str, Any], popup: Mapping[str, Any]) -> str:
    additional = popup.get("additional-info") or {}
    diff = popup.get("difficulty") or additional.get("difficulty")
    if isinstance(diff, str):
        mapped = _DIFFICULTY_TEXT_MAP.get(diff.strip().lower())
        if mapped:
            return mapped

    # Davos-style integer clients-sub-id / type (2614–2617).
    for candidate in (popup.get("clients-sub-id"), item.get("type")):
        cid = _safe_int(candidate)
        if cid in _DIFFICULTY_ID_MAP:
            return _DIFFICULTY_ID_MAP[cid]

    # String type like "2614-easy"
    raw_type = item.get("type")
    if isinstance(raw_type, str) and "-" in raw_type:
        suffix = raw_type.split("-", 1)[1].strip().lower()
        if suffix in _DIFFICULTY_TEXT_MAP:
            return _DIFFICULTY_TEXT_MAP[suffix]
        prefix_id = _safe_int(raw_type.split("-", 1)[0])
        if prefix_id in _DIFFICULTY_ID_MAP:
            return _DIFFICULTY_ID_MAP[prefix_id]

    subtitle = (popup.get("subtitle") or item.get("subtitle") or "").lower()
    for token in ("skiroute", "ski route", "difficult", "hard", "black", "medium", "easy", "green"):
        if token in subtitle:
            return _DIFFICULTY_TEXT_MAP[token]

    return "unknown"


def _detect_valley_run(name: str, subtitle: str) -> bool:
    combined = f"{subtitle} {name}".lower()
    return any(marker in combined for marker in ("valley run", "talabfahrt"))


def _clean_time_str(value: Any) -> str | None:
    if value is None:
        return None
    s = str(value).strip()
    return s if s else None


def parse_intermaps_payload(
    payload: Mapping[str, Any],
    sector: Sector,
    *,
    snapshot_utc: datetime,
    local_date: date,
    poll_slot: str,
    entity_tags: Mapping[str, EntityTag] | None = None,
) -> IntermapsResult:
    """Parse an Intermaps ``/data`` JSON payload into normalized entities and snapshot rows."""
    entity_tags = entity_tags or {}
    entity_rows: list[dict[str, Any]] = []
    snapshot_rows: list[dict[str, Any]] = []

    lifts_total = 0
    lifts_open = 0
    pistes_total = 0
    pistes_open = 0

    naive_utc = snapshot_utc.replace(tzinfo=None)

    for source_key, entity_type in (("lifts", "lift"), ("slopes", "piste")):
        items = payload.get(source_key) or []
        for item in items:
            raw_id = item.get("id")
            if not raw_id:
                continue
            popup = item.get("popup") or {}
            info = popup.get("info") or {}
            additional = popup.get("additional-info") or {}

            entity_id = f"{sector.sector_id}:{raw_id}"
            name = str(popup.get("title") or raw_id).strip()
            subtitle = str(popup.get("subtitle") or item.get("subtitle") or "").strip()
            num = item.get("number") if item.get("number") is not None else popup.get("number")
            official_number_ref = str(num).strip() if num is not None and str(num).strip() else None

            if entity_type == "lift":
                subtype = _map_lift_subtype(subtitle)
                is_valley_default = False
            else:
                subtype = _map_piste_subtype(item, popup)
                is_valley_default = _detect_valley_run(name, subtitle)

            tag = entity_tags.get(entity_id)
            is_valley_run = (
                tag.is_valley_run
                if tag is not None and tag.is_valley_run is not None
                else is_valley_default
            )
            is_connector = (
                bool(tag.is_connector)
                if tag is not None and tag.is_connector is not None
                else False
            )
            is_highpoint = (
                bool(tag.is_highpoint)
                if tag is not None and tag.is_highpoint is not None
                else False
            )

            entity_rows.append(
                {
                    "entity_id": entity_id,
                    "sector_id": sector.sector_id,
                    "entity_type": entity_type,
                    "name": name,
                    "official_number_ref": official_number_ref,
                    "subtype": subtype,
                    "is_valley_run": is_valley_run,
                    "is_connector": is_connector,
                    "is_highpoint": is_highpoint,
                    "bottom_elev_m": _safe_int(additional.get("altitude-valley")),
                    "top_elev_m": _safe_int(additional.get("altitude-mountain")),
                    "length_m": _safe_int(additional.get("length")),
                    "scheduled_open_time": _clean_time_str(info.get("opening-hours-from")),
                    "scheduled_close_time": _clean_time_str(info.get("opening-hours-to")),
                }
            )

            raw_status = item.get("status")
            if raw_status is None:
                raw_status = popup.get("status")
            raw_status_str = str(raw_status) if raw_status is not None else "unknown"
            warnings = popup.get("warning-messages") or []
            norm_status, groomed, note_or_reason = normalize_intermaps_status(
                raw_status_str,
                warnings,
            )

            snapshot_rows.append(
                {
                    "snapshot_utc": naive_utc,
                    "local_date": local_date,
                    "poll_slot": poll_slot,
                    "sector_id": sector.sector_id,
                    "entity_id": entity_id,
                    "entity_type": entity_type,
                    "raw_status": raw_status_str,
                    "normalized_status": norm_status,
                    "groomed": groomed,
                    "note_or_reason": note_or_reason,
                }
            )

            if entity_type == "lift":
                lifts_total += 1
                if norm_status == "open":
                    lifts_open += 1
            else:
                pistes_total += 1
                if norm_status == "open":
                    pistes_open += 1

    last_update_raw = payload.get("lastUpdate")
    last_update = str(last_update_raw).strip() if last_update_raw else None

    return IntermapsResult(
        sector_id=sector.sector_id,
        entities_df=build_dataframe(entity_rows, ENTITIES_SCHEMA),
        snapshots_df=build_dataframe(snapshot_rows, DAILY_STATUS_SNAPSHOTS_SCHEMA),
        lifts_total=lifts_total,
        lifts_open=lifts_open,
        pistes_total=pistes_total,
        pistes_open=pistes_open,
        last_update=last_update,
    )


def fetch_intermaps_sector(
    client: PoliteHttpClient,
    sector: Sector,
    *,
    snapshot_utc: datetime,
    local_date: date,
    poll_slot: str,
    entity_tags: Mapping[str, EntityTag] | None = None,
    lang: str = "en",
) -> IntermapsResult:
    """Fetch and parse a single Intermaps sector, isolating HTTP/parse errors."""
    url = build_intermaps_data_url(sector.endpoint_slug_or_url, lang=lang)
    try:
        payload = client.get_json(url, headers={"Accept": "application/json"})
        return parse_intermaps_payload(
            payload,
            sector,
            snapshot_utc=snapshot_utc,
            local_date=local_date,
            poll_slot=poll_slot,
            entity_tags=entity_tags,
        )
    except Exception as exc:  # noqa: BLE001 — isolated per-sector per Section 4
        logger.error("Intermaps fetch failed for %s (%s): %s", sector.sector_id, url, exc)
        return IntermapsResult(
            sector_id=sector.sector_id,
            entities_df=build_dataframe([], ENTITIES_SCHEMA),
            snapshots_df=build_dataframe([], DAILY_STATUS_SNAPSHOTS_SCHEMA),
            error=str(exc),
        )
