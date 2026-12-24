"""Unit tests for Tier B adapters (open-piste & LiftRadar) using MockTransport."""

from __future__ import annotations

import io
import json
from datetime import date
from pathlib import Path

import duckdb
import httpx
import polars as pl

from alpine_lift_tracker.adapters.liftradar import sync_liftradar
from alpine_lift_tracker.adapters.open_piste import sync_open_piste
from alpine_lift_tracker.http_client import PoliteHttpClient
from alpine_lift_tracker.registry import Destination, Registry, Sector
from alpine_lift_tracker.schema import validate_snapshots_df
from alpine_lift_tracker.views import register_views


def _parquet_bytes(df: pl.DataFrame) -> bytes:
    buf = io.BytesIO()
    df.write_parquet(buf)
    return buf.getvalue()


def test_sync_open_piste_normalizes_and_is_idempotent(tmp_path: Path) -> None:
    lifts = pl.DataFrame(
        {
            "resort_slug": ["val-thorens", "other-resort"],
            "scraped_at": ["2026-12-22T08:00:00Z", "2026-12-22T08:00:00Z"],
            "sector": ["PELEVOS", "OTHER"],
            "name": ["TC MERCANTOUR", "IGNORED LIFT"],
            "lift_type": ["gondola", "chairlift"],
            "status": ["on_hold", "open"],
            "opening_time": ["09:00", "09:00"],
            "closing_time": ["16:30", "16:30"],
        }
    )
    pistes = pl.DataFrame(
        {
            "resort_slug": ["val-thorens", "val-thorens"],
            "scraped_at": ["2026-12-22T08:00:00Z", "2026-12-22T08:00:00Z"],
            "sector": ["PELEVOS", "PELEVOS"],
            "name": ["BOULEVARD", "NORDIC LOOP"],
            "difficulty": ["blue", "green"],
            "activity_type": ["downhill", "cross_country"],
            "status": ["open", "open"],
            "grooming": ["groomed_morning", "not_groomed"],
            "opening_time": ["09:00", "09:00"],
            "closing_time": ["16:30", "16:30"],
        }
    )
    weather = pl.DataFrame(
        {
            "resort_slug": ["val-thorens", "val-thorens"],
            "scraped_at": ["2026-12-22T05:00:00Z", "2026-12-22T14:00:00Z"],
            "base_snow_depth_cm": [95, 100],
            "summit_snow_depth_cm": [165, 170],
            "base_fresh_snow_cm": [5, 10],
            "summit_fresh_snow_cm": [8, 15],
            "avalanche_risk": [3, 3],
            "wind_speed_kmh": [18, 25],
            "summit_temp_morning_c": [-6.0, -6.0],
            "summit_temp_afternoon_c": [-4.0, -3.5],
            "lifts_open": [27, 29],
            "lifts_total": [29, 29],
        }
    )
    lifts_bytes = _parquet_bytes(lifts)
    pistes_bytes = _parquet_bytes(pistes)
    weather_bytes = _parquet_bytes(weather)

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.endswith("/snapshots/index.json"):
            return httpx.Response(200, json={"dates": [{"date": "2026-12-22"}]})
        if url.endswith("/_SUCCESS"):
            return httpx.Response(200, text="")
        if url.endswith("/lifts.parquet"):
            return httpx.Response(200, content=lifts_bytes)
        if url.endswith("/pistes.parquet"):
            return httpx.Response(200, content=pistes_bytes)
        if url.endswith("/weather.parquet"):
            return httpx.Response(200, content=weather_bytes)
        if url.endswith("/resorts.parquet"):
            return httpx.Response(404)
        return httpx.Response(404)

    reg = Registry(
        destinations=(
            Destination("les_3_vallees", "Les 3 Vallées", "FR", "Savoie"),
        ),
        sectors=(
            Sector(
                sector_id="val_thorens",
                destination_id="les_3_vallees",
                sector_name="Val Thorens",
                provider="open_piste",
                endpoint_slug_or_url="val-thorens",
            ),
        ),
    )

    data_dir = tmp_path / "data"
    cache_dir = tmp_path / "cache"
    with PoliteHttpClient(
        cache_dir=cache_dir,
        min_interval_sec=0.0,
        transport=httpx.MockTransport(handler),
    ) as client:
        res1 = sync_open_piste(client, reg, data_dir=data_dir, cache_dir=cache_dir)
        assert res1.error is None
        assert res1.skipped_existing is False
        assert res1.lifts_rows == 1
        assert res1.pistes_rows == 1  # cross_country filtered out
        assert res1.snapshot_file is not None
        assert res1.metrics_file is not None
        assert res1.metrics_rows == 1
        mdf = pl.read_parquet(res1.metrics_file)
        mrow = mdf.row(0, named=True)
        assert mrow["snow_base_cm"] == 100
        assert mrow["snow_mountain_cm"] == 170
        assert mrow["fresh_snow_24h_cm"] == 15
        assert mrow["avalanche_level"] == 3
        assert mrow["lifts_open"] == 29

        con = duckdb.connect(":memory:")
        try:
            views = register_views(con, data_dir)
            assert "daily_resort_metrics" in views
            n = con.execute("SELECT COUNT(*) FROM daily_resort_metrics").fetchone()[0]
            assert n == 1
        finally:
            con.close()

        df = pl.read_parquet(res1.snapshot_file)
        validate_snapshots_df(df)
        rows = {r["entity_type"]: r for r in df.iter_rows(named=True)}
        assert rows["lift"]["normalized_status"] == "wind_hold"
        assert rows["piste"]["groomed"] is True

        # Second call skips writing without overwriting
        orig_bytes = res1.snapshot_file.read_bytes()
        res2 = sync_open_piste(client, reg, data_dir=data_dir, cache_dir=cache_dir)
        assert res2.skipped_existing is True
        assert res2.snapshot_file == res1.snapshot_file
        assert res1.snapshot_file.read_bytes() == orig_bytes


def test_sync_liftradar_etag_304_and_history(tmp_path: Path) -> None:
    index_payload = {
        "generated_at": "2026-12-23T10:00:00+01:00",
        "resorts": [
            {
                "id": "ski-arlberg",
                "country": "at",
                "name": "Ski Arlberg",
                "lifts": {"open": 80, "total": 85},
                "slopes": {"open_km": 220.0, "total_km": 300.0},
                "snow": {"valley_cm": 50, "mountain_cm": 130, "fresh_cm": 10},
                "avalanche": {"danger_level": 2},
                "lift_history": "history/at/ski-arlberg.lifts.json",
            }
        ],
    }
    runs_payload = {
        "id": "ski-arlberg",
        "country": "at",
        "runs": {
            "time": ["2026-12-22T09:40:00+01:00", "2026-12-22T13:40:00+01:00"],
            "status": ["open", "open"],
            "lifts_open": [78, 80],
            "lifts_total": [85, 85],
            "slopes_open": [140, 145],
            "slopes_total": [199, 199],
            "slopes_open_km": [210.0, 220.0],
            "mountain_cm": [125, 130],
            "valley_cm": [45, 50],
            "fresh_cm": [5, 10],
        },
    }
    lifts_hist_payload = {
        "id": "ski-arlberg",
        "country": "at",
        "lifts": [
            {"id": "L_41491", "ref": None, "name": "Auenfeldjet", "type": "gondola"}
        ],
        "changes": {
            "time": ["2026-12-22T09:15:00+01:00"],
            "lift": ["L_41491"],
            "status": ["open"],
        },
    }
    seen_if_none_match: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == "https://liftradar.eu/json/index.json":
            inm = request.headers.get("If-None-Match")
            seen_if_none_match.append(inm)
            if inm == '"v1"':
                return httpx.Response(304)
            return httpx.Response(
                200,
                content=json.dumps(index_payload).encode("utf-8"),
                headers={"ETag": '"v1"', "Content-Type": "application/json"},
            )
        if url == "https://liftradar.eu/history/at/ski-arlberg.json":
            return httpx.Response(200, json=runs_payload)
        if url == "https://liftradar.eu/history/at/ski-arlberg.lifts.json":
            return httpx.Response(200, json=lifts_hist_payload)
        return httpx.Response(404)

    reg = Registry(
        destinations=(Destination("ski_arlberg", "Ski Arlberg", "AT", "Tyrol"),),
        sectors=(
            Sector(
                sector_id="ski_arlberg",
                destination_id="ski_arlberg",
                sector_name="Ski Arlberg",
                provider="intermaps",
                endpoint_slug_or_url="skiarlberg",
                liftradar_id="at/ski-arlberg",
            ),
        ),
    )

    data_dir = tmp_path / "data"
    cache_dir = tmp_path / "cache"
    with PoliteHttpClient(
        cache_dir=cache_dir,
        min_interval_sec=0.0,
        transport=httpx.MockTransport(handler),
    ) as client:
        res1 = sync_liftradar(
            client,
            reg,
            data_dir=data_dir,
            cache_dir=cache_dir,
            local_date=date(2026, 12, 23),
            poll_slot="midday_1230",
        )
        assert res1.error is None
        assert res1.index_status_code == 200
        assert res1.metrics_rows == 1
        assert res1.run_history_rows == 2
        assert res1.lift_history_rows == 1

        # Second call sends ETag and receives 304 without rewriting metrics or history
        res2 = sync_liftradar(
            client,
            reg,
            data_dir=data_dir,
            cache_dir=cache_dir,
            local_date=date(2026, 12, 23),
            poll_slot="midday_1230",
        )
        assert res2.index_status_code == 304
        assert seen_if_none_match[-1] == '"v1"'
        assert res2.metrics_file is None
        assert res2.run_history_files == []
        assert res2.lift_history_files == []
