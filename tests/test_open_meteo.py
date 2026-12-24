"""Unit tests for the Open-Meteo hourly weather adapter and DuckDB weather views."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb
import httpx
import polars as pl

from alpine_lift_tracker.adapters.open_meteo import ARCHIVE_URL, FORECAST_URL, fetch_weather_range
from alpine_lift_tracker.http_client import PoliteHttpClient
from alpine_lift_tracker.registry import Destination, Registry
from alpine_lift_tracker.views import register_views


def _sample_registry() -> Registry:
    return Registry(
        destinations=(
            Destination(
                destination_id="ski_arlberg",
                name="Ski Arlberg",
                country="AT",
                region="Tyrol / Vorarlberg",
                top_elev_m=2811,
                ridge_elev_m=2180,
                latitude=47.1306,
                longitude=10.1958,
            ),
        ),
        sectors=(),
    )


def test_fetch_weather_range_forecast_and_immutability(tmp_path: Path) -> None:
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        return httpx.Response(
            200,
            json={
                "elevation": 2180.0,
                "hourly": {
                    "time": [
                        "2026-12-23T10:00",
                        "2026-12-24T10:00",
                        "2026-12-24T14:00",
                    ],
                    "temperature_2m": [-6.0, -2.8, -3.4],
                    "relative_humidity_2m": [65, 88, 94],
                    "wind_speed_10m": [15.0, 32.3, 42.5],
                    "wind_gusts_10m": [38.0, 87.1, 96.8],
                    "wind_direction_10m": [265, 277, 270],
                    "freezing_level_height": [1750.0, 1970.0, 1930.0],
                    "snowfall": [0.1, 0.0, 0.35],
                    "rain": [0.0, 0.0, 0.0],
                    "precipitation": [0.1, 0.0, 0.4],
                    "snow_depth": [0.82, 0.85, 0.90],
                    "weather_code": [3, 71, 73],
                    "cloud_cover": [45, 95, 100],
                    "visibility": [18000.0, 1200.0, 350.0],
                    "shortwave_radiation": [310.0, 120.0, 45.0],
                },
            },
        )

    data_dir = tmp_path / "data"
    with PoliteHttpClient(
        min_interval_sec=0.0,
        transport=httpx.MockTransport(handler),
    ) as client:
        res1 = fetch_weather_range(
            client,
            _sample_registry(),
            data_dir=data_dir,
            start_date=date(2026, 12, 23),
            end_date=date(2026, 12, 24),
            today_alpine=date(2026, 12, 24),
        )
        assert seen_urls[0].startswith(FORECAST_URL)
        assert res1.errors == []
        assert res1.dates_written == ["2026-12-23", "2026-12-24"]
        assert res1.rows_written == 3

        f24 = data_dir / "weather" / "hourly" / "2026-27" / "12" / "2026-12-24.parquet"
        assert f24.exists()
        orig_bytes = f24.read_bytes()
        df24 = pl.read_parquet(f24)
        assert df24["wind_gust_kmh"].max() == 96.8
        assert df24["visibility_m"].min() == 350.0
        assert df24["weather_code"].max() == 73
        assert df24["snow_depth_m"].max() == 0.90
        assert df24["rel_humidity_pct"].max() == 94

        # Second call skips existing immutable files without making HTTP requests
        res2 = fetch_weather_range(
            client,
            _sample_registry(),
            data_dir=data_dir,
            start_date=date(2026, 12, 23),
            end_date=date(2026, 12, 24),
            today_alpine=date(2026, 12, 24),
        )
        assert res2.dates_written == []
        assert res2.dates_skipped == ["2026-12-23", "2026-12-24"]
        assert len(seen_urls) == 1
        assert f24.read_bytes() == orig_bytes

        # Suffixed enriched rerun keeps original file intact and DuckDB deduplicates cleanly
        res3 = fetch_weather_range(
            client,
            _sample_registry(),
            data_dir=data_dir,
            start_date=date(2026, 12, 24),
            end_date=date(2026, 12, 24),
            allow_collision_suffix=True,
            today_alpine=date(2026, 12, 24),
        )
        assert len(res3.files_written) == 1
        assert res3.files_written[0] != f24
        assert f24.read_bytes() == orig_bytes

    con = duckdb.connect(":memory:")
    try:
        views = register_views(con, data_dir)
        assert "weather_hourly" in views
        assert "weather_daily_ski_hours" in views
        row = con.execute(
            """
            SELECT
                ridge_gust_max_kmh,
                wind_dir_at_max_gust_deg,
                visibility_min_m,
                snow_depth_max_m,
                cloud_cover_avg_pct,
                shortwave_rad_max_wm2,
                rel_humidity_avg_pct,
                rain_24h_mm
            FROM weather_daily_ski_hours
            WHERE local_date = DATE '2026-12-24'
            """
        ).fetchone()
        assert row == (96.8, 270, 350.0, 0.90, 97.5, 120.0, 91.0, 0.0)
        # Ensure deduplicated view has exactly 2 rows for Dec 24 despite suffixed duplicate file
        count24 = con.execute(
            "SELECT COUNT(*) FROM weather_hourly WHERE local_date = DATE '2026-12-24'"
        ).fetchone()[0]
        assert count24 == 2
    finally:
        con.close()


def test_fetch_weather_range_routes_old_dates_to_archive(tmp_path: Path) -> None:
    seen_urls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_urls.append(str(request.url))
        return httpx.Response(
            200,
            json={
                "elevation": 2180.0,
                "hourly": {
                    "time": ["2025-02-28T12:00"],
                    "temperature_2m": [-5.5],
                    "relative_humidity_2m": [72],
                    "wind_speed_10m": [20.0],
                    "wind_gusts_10m": [52.0],
                    "wind_direction_10m": [280],
                    "snowfall": [0.5],
                    "rain": [0.0],
                    "precipitation": [0.5],
                    "snow_depth": [1.15],
                    "weather_code": [71],
                    "cloud_cover": [80],
                    "shortwave_radiation": [210.0],
                },
            },
        )

    data_dir = tmp_path / "data"
    with PoliteHttpClient(
        min_interval_sec=0.0,
        transport=httpx.MockTransport(handler),
    ) as client:
        res = fetch_weather_range(
            client,
            _sample_registry(),
            data_dir=data_dir,
            start_date=date(2025, 2, 28),
            end_date=date(2025, 2, 28),
            today_alpine=date(2026, 12, 24),
        )
    assert seen_urls[0].startswith(ARCHIVE_URL)
    assert res.rows_written == 1
    df = pl.read_parquet(res.files_written[0])
    assert df["model"][0] == "open_meteo_archive"
    assert df["freezing_level_m"][0] is None
    assert df["visibility_m"][0] is None
    assert df["snow_depth_m"][0] == 1.15
    assert df["weather_code"][0] == 71
    assert df["rel_humidity_pct"][0] == 72
