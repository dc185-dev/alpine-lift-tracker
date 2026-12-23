"""Unit tests for the reusable Intermaps adapter using real captured payload samples."""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from alpine_lift_tracker.adapters.intermaps import (
    build_intermaps_data_url,
    normalize_intermaps_status,
    parse_intermaps_payload,
)
from alpine_lift_tracker.registry import EntityTag, Sector
from alpine_lift_tracker.schema import validate_snapshots_df

ARLBERG_SAMPLE = {
    "lifts": [
        {
            "id": "L_41491",
            "number": None,
            "type": 23,
            "status": "open",
            "subtitle": "Mono-cable gondola",
            "popup": {
                "id": "41491",
                "oid": "41491",
                "lynx-type": "lift",
                "title": "Auenfeldjet",
                "subtitle": "Mono-cable gondola",
                "status": "open",
                "warning-messages": [],
                "info": {"opening-hours-from": "09:15", "opening-hours-to": "16:00"},
                "additional-info": {
                    "altitude-mountain": 1786,
                    "altitude-valley": 1719,
                    "capacity": 1490,
                },
            },
        },
        {
            "id": "L_41108",
            "number": None,
            "type": 17,
            "status": "open",
            "subtitle": "Funitel",
            "popup": {
                "title": "Galzigbahn",
                "subtitle": "Funitel",
                "status": "open",
                "warning-messages": [],
                "info": {"opening-hours-from": "08:45", "opening-hours-to": "16:15"},
                "additional-info": {"altitude-mountain": 2086, "altitude-valley": 1320},
            },
        },
    ],
    "slopes": [
        {
            "id": "R_41132",
            "number": "50",
            "type": "2614-easy",
            "status": "open",
            "subtitle": "Slopes, Easy, Valley run",
            "popup": {
                "number": "50",
                "difficulty": "easy",
                "title": "50 Zammermoos - St. Anton",
                "subtitle": "Slopes, Easy, Valley run",
                "status": "open",
                "warning-messages": [],
                "additional-info": {"difficulty": "easy", "length": 3521},
            },
        },
        {
            "id": "R_41133",
            "number": "52",
            "type": "2616-difficult",
            "status": "closed",
            "subtitle": "Slopes, Difficult",
            "popup": {
                "number": "52",
                "difficulty": "difficult",
                "title": "52 Kandahar Galzig",
                "subtitle": "Slopes, Difficult",
                "status": "closed",
                "warning-messages": ["High wind on upper ridge"],
                "additional-info": {"difficulty": "difficult", "length": 2146},
            },
        },
    ],
    "routes": [{"id": "X_1", "status": "open", "popup": {"title": "Bus"}}],
    "lastUpdate": "",
}

DAVOS_SAMPLE = {
    "lifts": [
        {
            "id": "L_55",
            "number": None,
            "type": 2602,
            "status": "unknown",
            "subtitle": "2-chair lift",
            "popup": {
                "clients-sub-id": 2602,
                "title": "Carjöler Rank - Fuxägufer",
                "subtitle": "2-chair lift",
                "status": "unknown",
                "warning-messages": [],
                "additional-info": {"capacity": 1200, "length": 1480},
            },
        },
        {
            "id": "L_10773",
            "number": None,
            "type": 2602,
            "status": "open",
            "subtitle": "2-chair lift",
            "popup": {
                "clients-sub-id": 2602,
                "title": "Sessellift Schatzalp - Strelaberg",
                "subtitle": "2-chair lift",
                "status": "open",
                "warning-messages": [],
                "additional-info": {"capacity": 700, "length": 755},
            },
        },
    ],
    "slopes": [
        {
            "id": "R_253",
            "number": "3",
            "type": 2614,
            "status": "unknown",
            "subtitle": "slope (easy)",
            "popup": {
                "clients-sub-id": 2614,
                "number": "3",
                "title": "3 Trainer",
                "subtitle": "slope (easy)",
                "status": "unknown",
                "warning-messages": [],
            },
        },
        {
            "id": "R_10775",
            "number": "1",
            "type": 2614,
            "status": "closed",
            "subtitle": "slope (easy)",
            "popup": {
                "clients-sub-id": 2614,
                "number": "1",
                "title": "Strela Standard 1",
                "subtitle": "slope (easy)",
                "status": "closed",
                "warning-messages": [],
                "additional-info": {"length": 4700, "length-open": 0},
            },
        },
        {
            "id": "R_999",
            "number": "7",
            "type": 2617,
            "status": "open_groomed",
            "subtitle": "skiroute",
            "popup": {
                "clients-sub-id": 2617,
                "number": "7",
                "title": "Route 7",
                "subtitle": "skiroute",
                "status": "open_groomed",
                "warning-messages": [],
            },
        },
    ],
    "lastUpdate": "2026-12-17T06:17:18",
}


def test_build_intermaps_data_url_single_and_channel() -> None:
    assert (
        build_intermaps_data_url("skiarlberg")
        == "https://winter.intermaps.com/skiarlberg/data?lang=en"
    )
    assert (
        build_intermaps_data_url("davos/swiss")
        == "https://winter.intermaps.com/davos/data?lang=en&channel=swiss"
    )
    assert (
        build_intermaps_data_url("https://winter.intermaps.com/davos/swiss")
        == "https://winter.intermaps.com/davos/data?lang=en&channel=swiss"
    )


@pytest.mark.parametrize(
    ("raw", "expected_status", "expected_groomed"),
    [
        ("open", "open", None),
        ("open_groomed", "open", True),
        ("open_ungroomed", "open", False),
        ("open_waitingtimes", "open", None),
        ("partially_open", "open", None),
        ("in_preparation", "preparation", None),
        ("closed_atmos", "wind_hold", None),
        ("closed", "closed", None),
        ("closed_avalanche", "closed", None),
        ("closed_outoforder", "closed", None),
        ("unknown", "unknown", None),
        ("something_new", "unknown", None),
    ],
)
def test_normalize_intermaps_status_variants(
    raw: str, expected_status: str, expected_groomed: bool | None
) -> None:
    status, groomed, _ = normalize_intermaps_status(raw)
    assert status == expected_status
    assert groomed is expected_groomed


def test_parse_ski_arlberg_payload() -> None:
    sector = Sector(
        sector_id="ski_arlberg",
        destination_id="ski_arlberg",
        sector_name="Ski Arlberg",
        provider="intermaps",
        endpoint_slug_or_url="skiarlberg",
    )
    tags = {"ski_arlberg:L_41491": EntityTag(entity_id="ski_arlberg:L_41491", is_connector=True)}
    res = parse_intermaps_payload(
        ARLBERG_SAMPLE,
        sector,
        snapshot_utc=datetime(2026, 12, 23, 11, 30, tzinfo=timezone.utc),
        local_date=date(2026, 12, 23),
        poll_slot="midday_1230",
        entity_tags=tags,
    )
    validate_snapshots_df(res.snapshots_df)
    assert res.error is None
    assert res.lifts_total == 2
    assert res.lifts_open == 2
    assert res.pistes_total == 2
    assert res.pistes_open == 1  # non-alpine routes excluded

    entities = {r["entity_id"]: r for r in res.entities_df.iter_rows(named=True)}
    auen = entities["ski_arlberg:L_41491"]
    assert auen["name"] == "Auenfeldjet"
    assert auen["subtype"] == "gondola"
    assert auen["is_connector"] is True
    assert auen["bottom_elev_m"] == 1719
    assert auen["top_elev_m"] == 1786
    assert auen["scheduled_open_time"] == "09:15"
    assert auen["scheduled_close_time"] == "16:00"

    valley = entities["ski_arlberg:R_41132"]
    assert valley["subtype"] == "blue"
    assert valley["is_valley_run"] is True
    assert valley["length_m"] == 3521

    black = entities["ski_arlberg:R_41133"]
    assert black["subtype"] == "black"
    assert black["is_valley_run"] is False

    snaps = {r["entity_id"]: r for r in res.snapshots_df.iter_rows(named=True)}
    assert snaps["ski_arlberg:R_41133"]["note_or_reason"] == "High wind on upper ridge"


def test_parse_davos_payload_integer_difficulty_ids() -> None:
    sector = Sector(
        sector_id="davos_klosters",
        destination_id="davos_klosters",
        sector_name="Davos Klosters",
        provider="intermaps",
        endpoint_slug_or_url="davos/swiss",
    )
    res = parse_intermaps_payload(
        DAVOS_SAMPLE,
        sector,
        snapshot_utc=datetime(2026, 12, 23, 11, 30, tzinfo=timezone.utc),
        local_date=date(2026, 12, 23),
        poll_slot="midday_1230",
    )
    validate_snapshots_df(res.snapshots_df)
    assert res.lifts_total == 2
    assert res.lifts_open == 1
    assert res.pistes_total == 3
    assert res.pistes_open == 1
    assert res.last_update == "2026-12-17T06:17:18"

    entities = {r["entity_id"]: r for r in res.entities_df.iter_rows(named=True)}
    assert entities["davos_klosters:L_55"]["subtype"] == "chairlift"
    assert entities["davos_klosters:R_253"]["subtype"] == "blue"
    assert entities["davos_klosters:R_10775"]["length_m"] == 4700
    assert entities["davos_klosters:R_999"]["subtype"] == "ski_route"

    snaps = {r["entity_id"]: r for r in res.snapshots_df.iter_rows(named=True)}
    assert snaps["davos_klosters:R_999"]["groomed"] is True
