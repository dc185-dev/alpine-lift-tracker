"""Immutable Parquet partitioning and write-once storage helpers."""

from __future__ import annotations

import io
import os
from datetime import date, datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl

TZ_ALPINE = ZoneInfo("Europe/Zurich")


def compute_season(local_date: date) -> str:
    """Compute Alpine winter season identifier (Nov–Oct), e.g. '2026-27'."""
    year = local_date.year
    if local_date.month >= 11:
        return f"{year}-{(year + 1) % 100:02d}"
    return f"{year - 1}-{year % 100:02d}"


def infer_poll_slot(local_dt: datetime) -> str:
    """Infer poll slot from Europe/Zurich local time.

    Returns ``"manual"`` outside operating ski hours (08:30–16:15 CET/CEST) so
    off-hours runs never pollute daytime reliability slots regardless of whether
    a resort freezes its status overnight (e.g. Arlberg) or flips closed (e.g. Obergurgl).
    """
    if local_dt.tzinfo is not None:
        local_dt = local_dt.astimezone(TZ_ALPINE)
    minutes = local_dt.hour * 60 + local_dt.minute
    if minutes < 8 * 60 + 30 or minutes > 16 * 60 + 15:
        return "manual"
    if minutes < 11 * 60 + 30:
        return "morning_1000"
    if minutes < 14 * 60:
        return "midday_1230"
    return "afternoon_1500"


def snapshot_path(data_dir: Path, local_date: date, slot: str) -> Path:
    """Return canonical snapshot path: data/{season}/{month}/{YYYY-MM-DD}_{slot}.parquet."""
    season = compute_season(local_date)
    month = f"{local_date.month:02d}"
    return data_dir / season / month / f"{local_date.isoformat()}_{slot}.parquet"


def liftradar_metrics_path(data_dir: Path, local_date: date, slot: str) -> Path:
    """Return canonical LiftRadar metrics path."""
    season = compute_season(local_date)
    month = f"{local_date.month:02d}"
    return (
        data_dir
        / "liftradar"
        / "metrics"
        / season
        / month
        / f"{local_date.isoformat()}_{slot}.parquet"
    )


def registry_entities_path(data_dir: Path, local_date: date, slot: str) -> Path:
    """Return canonical entity catalog snapshot path."""
    return data_dir / "registry" / f"{local_date.isoformat()}_{slot}_entities.parquet"


def weather_hourly_path(data_dir: Path, local_date: date) -> Path:
    """Return canonical immutable hourly weather path per day."""
    season = compute_season(local_date)
    month = f"{local_date.month:02d}"
    return data_dir / "weather" / "hourly" / season / month / f"{local_date.isoformat()}.parquet"


def open_piste_metrics_path(data_dir: Path, local_date: date) -> Path:
    """Return canonical immutable open-piste daily resort metrics path."""
    season = compute_season(local_date)
    month = f"{local_date.month:02d}"
    return (
        data_dir
        / "open_piste"
        / "metrics"
        / season
        / month
        / f"{local_date.isoformat()}_open_piste.parquet"
    )


def _resolve_non_existing_path(
    target: Path,
    *,
    allow_collision_suffix: bool,
    now_utc: datetime | None,
) -> Path:
    if not target.exists():
        return target

    if not allow_collision_suffix:
        raise FileExistsError(f"Refusing to overwrite immutable Parquet file: {target}")

    ts_dt = now_utc or datetime.now(timezone.utc)
    if ts_dt.tzinfo is not None:
        ts_dt = ts_dt.astimezone(timezone.utc)
    ts = ts_dt.strftime("%H%M%S")

    candidate = target.with_name(f"{target.stem}_{ts}Z{target.suffix}")
    counter = 1
    while candidate.exists():
        candidate = target.with_name(f"{target.stem}_{ts}Z_{counter}{target.suffix}")
        counter += 1
    return candidate


def write_immutable_parquet(
    df: pl.DataFrame,
    target: Path,
    *,
    allow_collision_suffix: bool = True,
    now_utc: datetime | None = None,
    compression: str = "zstd",
) -> Path:
    """Write a ZSTD-compressed Parquet file without EVER overwriting an existing file.

    Uses exclusive file creation (`os.O_CREAT | os.O_EXCL`) so the OS kernel itself
    guarantees an existing file at the destination can never be overwritten.
    """
    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)

    buffer = io.BytesIO()
    df.write_parquet(buffer, compression=compression)
    payload = buffer.getvalue()

    final_path = _resolve_non_existing_path(
        target,
        allow_collision_suffix=allow_collision_suffix,
        now_utc=now_utc,
    )

    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
    while True:
        try:
            fd = os.open(str(final_path), flags, 0o644)
            break
        except FileExistsError:
            if not allow_collision_suffix:
                raise FileExistsError(
                    f"Refusing to overwrite immutable Parquet file: {final_path}"
                ) from None
            final_path = _resolve_non_existing_path(
                target,
                allow_collision_suffix=True,
                now_utc=datetime.now(timezone.utc),
            )

    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(payload)
            fh.flush()
    except Exception:
        final_path.unlink(missing_ok=True)
        raise

    return final_path
