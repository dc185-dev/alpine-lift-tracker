"""Unit tests for partitioning and strict Parquet immutability."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import polars as pl
import pytest

from alpine_lift_tracker.storage import (
    compute_season,
    infer_poll_slot,
    snapshot_path,
    write_immutable_parquet,
)


@pytest.mark.parametrize(
    ("d", "expected"),
    [
        (date(2026, 11, 1), "2026-27"),
        (date(2026, 12, 23), "2026-27"),
        (date(2027, 1, 15), "2026-27"),
        (date(2027, 4, 30), "2026-27"),
        (date(2027, 10, 31), "2026-27"),
        (date(2027, 11, 1), "2027-28"),
    ],
)
def test_compute_season_boundaries(d: date, expected: str) -> None:
    assert compute_season(d) == expected


@pytest.mark.parametrize(
    ("dt_utc", "expected_slot"),
    [
        (datetime(2026, 12, 23, 5, 0, tzinfo=timezone.utc), "manual"),  # 06:00 CET (pre-open)
        (datetime(2026, 12, 23, 9, 7, tzinfo=timezone.utc), "morning_1000"),  # 10:07 CET
        (datetime(2026, 12, 23, 11, 37, tzinfo=timezone.utc), "midday_1230"),  # 12:37 CET
        (datetime(2026, 12, 23, 13, 37, tzinfo=timezone.utc), "afternoon_1500"),  # 14:37 CET
        (datetime(2026, 12, 23, 14, 50, tzinfo=timezone.utc), "afternoon_1500"),  # 15:50 CET
        (datetime(2026, 12, 23, 21, 30, tzinfo=timezone.utc), "manual"),  # 22:30 CET (overnight)
    ],
)
def test_infer_poll_slot_cet(dt_utc: datetime, expected_slot: str) -> None:
    assert infer_poll_slot(dt_utc) == expected_slot


def test_snapshot_path_format(tmp_path: Path) -> None:
    p = snapshot_path(tmp_path / "data", date(2026, 12, 23), "midday_1230")
    assert p == tmp_path / "data" / "2026-27" / "12" / "2026-12-23_midday_1230.parquet"


def test_write_immutable_parquet_strict_refuses_overwrite(tmp_path: Path) -> None:
    target = tmp_path / "data" / "2026-27" / "12" / "2026-12-23_midday_1230.parquet"
    df1 = pl.DataFrame({"val": [1, 2, 3]})
    df2 = pl.DataFrame({"val": [99]})

    first = write_immutable_parquet(df1, target, allow_collision_suffix=False)
    assert first == target
    orig_bytes = first.read_bytes()

    with pytest.raises(FileExistsError):
        write_immutable_parquet(df2, target, allow_collision_suffix=False)

    assert first.read_bytes() == orig_bytes


def test_write_immutable_parquet_collision_suffix_preserves_original(tmp_path: Path) -> None:
    target = tmp_path / "data" / "2026-27" / "12" / "2026-12-23_midday_1230.parquet"
    df1 = pl.DataFrame({"val": [1]})
    df2 = pl.DataFrame({"val": [2]})

    first = write_immutable_parquet(
        df1,
        target,
        allow_collision_suffix=True,
        now_utc=datetime(2026, 12, 23, 11, 40, 0, tzinfo=timezone.utc),
    )
    orig_bytes = first.read_bytes()

    second = write_immutable_parquet(
        df2,
        target,
        allow_collision_suffix=True,
        now_utc=datetime(2026, 12, 23, 11, 52, 4, tzinfo=timezone.utc),
    )
    assert second != first
    assert second.name == "2026-12-23_midday_1230_115204Z.parquet"
    assert first.read_bytes() == orig_bytes
    assert pl.read_parquet(second)["val"].to_list() == [2]
