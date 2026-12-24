"""End-to-end Phase 1 & Phase 2 ingestion pipeline and DuckDB verification report."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import duckdb
import polars as pl

from alpine_lift_tracker.adapters.intermaps import IntermapsResult, fetch_intermaps_sector
from alpine_lift_tracker.adapters.liftradar import LiftRadarSyncResult, sync_liftradar
from alpine_lift_tracker.adapters.open_meteo import WeatherSyncResult, fetch_weather_range
from alpine_lift_tracker.adapters.open_piste import OpenPisteSyncResult, sync_open_piste
from alpine_lift_tracker.http_client import PoliteHttpClient
from alpine_lift_tracker.registry import load_registry
from alpine_lift_tracker.schema import (
    DAILY_STATUS_SNAPSHOTS_SCHEMA,
    ENTITIES_SCHEMA,
    build_dataframe,
    validate_snapshots_df,
)
from alpine_lift_tracker.storage import (
    TZ_ALPINE,
    infer_poll_slot,
    registry_entities_path,
    snapshot_path,
    write_immutable_parquet,
)
from alpine_lift_tracker.views import register_views

logger = logging.getLogger(__name__)


@dataclass
class PipelineSummary:
    local_date: date
    poll_slot: str
    snapshot_utc: datetime
    intermaps_snapshot_file: Path | None = None
    entities_file: Path | None = None
    intermaps_results: list[IntermapsResult] = field(default_factory=list)
    open_piste_result: OpenPisteSyncResult | None = None
    liftradar_result: LiftRadarSyncResult | None = None
    weather_result: WeatherSyncResult | None = None
    verification_markdown: str = ""
    registered_views: list[str] = field(default_factory=list)


def _format_verification_table(
    summary: PipelineSummary,
    *,
    connector_rows: list[dict[str, object]],
    sector_counts: list[dict[str, object]],
) -> str:
    lines: list[str] = [
        f"## Alpine Lift Tracker Verification ({summary.local_date.isoformat()} — `{summary.poll_slot}`)",
        "",
        f"- **Snapshot UTC:** `{summary.snapshot_utc.strftime('%Y-%m-%dT%H:%M:%SZ')}`",
    ]
    if summary.intermaps_snapshot_file:
        lines.append(f"- **Intermaps Parquet:** `{summary.intermaps_snapshot_file.as_posix()}`")
    if summary.entities_file:
        lines.append(f"- **Entities Parquet:** `{summary.entities_file.as_posix()}`")

    lines.extend(["", "### Key Connectors Live Status", ""])
    if connector_rows:
        lines.extend(
            [
                "| Entity ID | Name | Raw Status | Normalized Status | Hours | Elevations | Connector |",
                "| :--- | :--- | :--- | :--- | :--- | :--- | :--- |",
            ]
        )
        for cr in connector_rows:
            lines.append(
                f"| `{cr['entity_id']}` "
                f"| {cr['name']} "
                f"| `{cr['raw_status']}` "
                f"| `{cr['normalized_status']}` "
                f"| {cr.get('hours') or 'n/a'} "
                f"| {cr.get('elevations') or 'n/a'} "
                f"| {cr.get('is_connector')} |"
            )
    else:
        lines.append("_No tagged connectors found in this snapshot._")

    lines.extend(
        [
            "",
            "### Tier C Intermaps Totals (Read Back via DuckDB)",
            "",
            "| Sector | Lifts Open / Total | Pistes Open / Total | Last Update | Status |",
            "| :--- | :---: | :---: | :--- | :--- |",
        ]
    )
    errors_by_sector = {r.sector_id: r.error for r in summary.intermaps_results}
    last_updates = {r.sector_id: r.last_update for r in summary.intermaps_results}
    seen_sectors: set[str] = set()
    for row in sector_counts:
        sid = str(row["sector_id"])
        seen_sectors.add(sid)
        err = errors_by_sector.get(sid)
        lu = last_updates.get(sid) or "n/a"
        lines.append(
            f"| `{sid}` | {row['lifts_open']} / {row['lifts_total']} "
            f"| {row['pistes_open']} / {row['pistes_total']} "
            f"| `{lu}` | {'ERROR: ' + err if err else 'OK'} |"
        )
    for res in summary.intermaps_results:
        if res.sector_id not in seen_sectors:
            lines.append(
                f"| `{res.sector_id}` | 0 / 0 | 0 / 0 | `n/a` | ERROR: {res.error or 'empty'} |"
            )

    lines.extend(["", "### Tier B Open Feeds Summary", ""])
    lines.extend(
        [
            "| Source | Status | Details | Output Path |",
            "| :--- | :--- | :--- | :--- |",
        ]
    )
    if summary.open_piste_result is not None:
        op = summary.open_piste_result
        if op.error:
            lines.append(f"| `open-piste` | ERROR | {op.error} | — |")
        else:
            state = "SKIPPED (immutable exists)" if op.skipped_existing else "OK"
            path_str = f"`{op.snapshot_file.as_posix()}`" if op.snapshot_file else "—"
            lines.append(
                f"| `open-piste` | {state} | date=`{op.export_date}`, resorts={op.resorts_matched}, "
                f"lifts={op.lifts_rows}, pistes={op.pistes_rows}, metrics={op.metrics_rows} | {path_str} |"
            )
    else:
        lines.append("| `open-piste` | SKIPPED | disabled | — |")

    if summary.liftradar_result is not None:
        lr = summary.liftradar_result
        if lr.error:
            lines.append(f"| `LiftRadar` | ERROR | {lr.error} | — |")
        else:
            path_str = f"`{lr.metrics_file.as_posix()}`" if lr.metrics_file else "cached/unchanged"
            lines.append(
                f"| `LiftRadar` | OK (HTTP {lr.index_status_code}) | index={lr.index_resorts_total}, "
                f"metrics={lr.metrics_rows}, run_hist_rows={lr.run_history_rows} "
                f"({len(lr.run_history_files)} files), lift_hist_rows={lr.lift_history_rows} "
                f"({len(lr.lift_history_files)} files) | {path_str} |"
            )
    else:
        lines.append("| `LiftRadar` | SKIPPED | disabled | — |")

    if summary.weather_result is not None:
        wx = summary.weather_result
        if wx.errors and not wx.dates_written and not wx.dates_skipped:
            lines.append(f"| `Open-Meteo` | ERROR | {'; '.join(wx.errors)} | — |")
        elif wx.dates_written:
            paths = ", ".join(f"`{p.as_posix()}`" for p in wx.files_written)
            lines.append(
                f"| `Open-Meteo` | OK | dates={wx.dates_written}, rows={wx.rows_written} | {paths} |"
            )
        else:
            lines.append(
                f"| `Open-Meteo` | SKIPPED (immutable exists) | dates={wx.dates_skipped} | — |"
            )
    else:
        lines.append("| `Open-Meteo` | SKIPPED | disabled | — |")

    if summary.registered_views:
        lines.extend(
            [
                "",
                f"**DuckDB Views Registered:** {', '.join(f'`{v}`' for v in summary.registered_views)}",
            ]
        )

    return "\n".join(lines) + "\n"


def verify_snapshot_with_duckdb(
    data_dir: Path,
    snapshot_file: Path | None = None,
    entities_file: Path | None = None,
) -> tuple[list[dict[str, object]], list[dict[str, object]], list[str]]:
    """Query a snapshot Parquet file with DuckDB to verify schema and extract summary stats."""
    con = duckdb.connect(":memory:")
    try:
        views = register_views(con, data_dir)

        if snapshot_file is None or not snapshot_file.exists():
            # Pick the most recent non-open_piste snapshot file if available.
            candidates = sorted(
                p
                for p in data_dir.glob("*/*/*.parquet")
                if not p.name.endswith("_open_piste.parquet")
            )
            if not candidates:
                return [], [], views
            snapshot_file = candidates[-1]

        snap_posix = snapshot_file.resolve().as_posix()

        counts_rows = con.execute(
            f"""
            SELECT
                sector_id,
                COUNT(*) FILTER (WHERE entity_type = 'lift') AS lifts_total,
                COUNT(*) FILTER (WHERE entity_type = 'lift' AND normalized_status = 'open') AS lifts_open,
                COUNT(*) FILTER (WHERE entity_type = 'piste') AS pistes_total,
                COUNT(*) FILTER (WHERE entity_type = 'piste' AND normalized_status = 'open') AS pistes_open
            FROM read_parquet('{snap_posix}')
            GROUP BY sector_id
            ORDER BY sector_id;
            """
        ).fetchall()
        sector_counts = [
            {
                "sector_id": r[0],
                "lifts_total": r[1],
                "lifts_open": r[2],
                "pistes_total": r[3],
                "pistes_open": r[4],
            }
            for r in counts_rows
        ]

        connector_rows: list[dict[str, object]] = []
        if entities_file is None or not entities_file.exists():
            reg_candidates = sorted((data_dir / "registry").glob("*_entities.parquet"))
            entities_file = reg_candidates[-1] if reg_candidates else None

        if entities_file is not None and entities_file.exists():
            ent_posix = entities_file.resolve().as_posix()
            results = con.execute(
                f"""
                SELECT
                    s.entity_id,
                    e.name,
                    s.raw_status,
                    s.normalized_status,
                    e.scheduled_open_time,
                    e.scheduled_close_time,
                    e.bottom_elev_m,
                    e.top_elev_m,
                    e.is_connector
                FROM read_parquet('{snap_posix}') s
                LEFT JOIN read_parquet('{ent_posix}') e
                  ON s.entity_id = e.entity_id
                WHERE e.is_connector = TRUE OR s.entity_id = 'ski_arlberg:L_41491'
                ORDER BY s.entity_id;
                """
            ).fetchall()
            for res in results:
                hours = f"{res[4]}–{res[5]}" if res[4] and res[5] else None
                elev = f"{res[6]}m–{res[7]}m" if res[6] is not None and res[7] is not None else None
                connector_rows.append(
                    {
                        "entity_id": res[0],
                        "name": res[1] or res[0],
                        "raw_status": res[2],
                        "normalized_status": res[3],
                        "hours": hours,
                        "elevations": elev,
                        "is_connector": res[8],
                    }
                )
        else:
            res = con.execute(
                f"""
                SELECT entity_id, raw_status, normalized_status
                FROM read_parquet('{snap_posix}')
                WHERE entity_id = 'ski_arlberg:L_41491'
                LIMIT 1;
                """
            ).fetchone()
            if res is not None:
                connector_rows.append(
                    {
                        "entity_id": res[0],
                        "name": "Auenfeldjet",
                        "raw_status": res[1],
                        "normalized_status": res[2],
                        "hours": None,
                        "elevations": None,
                        "is_connector": None,
                    }
                )

        return connector_rows, sector_counts, views
    finally:
        con.close()


def run_pipeline(
    *,
    config_path: Path = Path("config/resorts.yaml"),
    data_dir: Path = Path("data"),
    cache_dir: Path = Path(".cache"),
    slot: str = "auto",
    include_tier_b: bool = True,
    include_weather: bool = True,
    strict_immutable: bool = False,
    now_utc: datetime | None = None,
) -> PipelineSummary:
    """Execute Phase 1 & Phase 2 ingestion and write strictly immutable Parquet outputs."""
    registry = load_registry(config_path)
    now_utc = now_utc or datetime.now(timezone.utc)
    if now_utc.tzinfo is None:
        now_utc = now_utc.replace(tzinfo=timezone.utc)
    local_dt = now_utc.astimezone(TZ_ALPINE)
    local_date = local_dt.date()
    poll_slot = infer_poll_slot(local_dt) if slot == "auto" else slot

    summary = PipelineSummary(
        local_date=local_date,
        poll_slot=poll_slot,
        snapshot_utc=now_utc,
    )

    all_entity_frames: list[pl.DataFrame] = []
    intermaps_snapshot_frames: list[pl.DataFrame] = []

    with PoliteHttpClient(cache_dir=cache_dir) as client:
        for sector in registry.sectors_for_provider("intermaps"):
            result = fetch_intermaps_sector(
                client,
                sector,
                snapshot_utc=now_utc,
                local_date=local_date,
                poll_slot=poll_slot,
                entity_tags=registry.entity_tags,
            )
            summary.intermaps_results.append(result)
            if not result.snapshots_df.is_empty():
                intermaps_snapshot_frames.append(result.snapshots_df)
            if not result.entities_df.is_empty():
                all_entity_frames.append(result.entities_df)

        if intermaps_snapshot_frames:
            combined_snaps = pl.concat(intermaps_snapshot_frames, how="vertical")
            validate_snapshots_df(combined_snaps)
            target = snapshot_path(data_dir, local_date, poll_slot)
            summary.intermaps_snapshot_file = write_immutable_parquet(
                combined_snaps,
                target,
                allow_collision_suffix=not strict_immutable,
                now_utc=now_utc,
            )
        else:
            combined_snaps = build_dataframe([], DAILY_STATUS_SNAPSHOTS_SCHEMA)
            logger.warning("No Intermaps snapshots fetched in this run.")

        if include_tier_b:
            op_res = sync_open_piste(
                client,
                registry,
                data_dir=data_dir,
                cache_dir=cache_dir,
            )
            summary.open_piste_result = op_res
            if op_res.entities_df is not None and not op_res.entities_df.is_empty():
                all_entity_frames.append(op_res.entities_df)

            lr_res = sync_liftradar(
                client,
                registry,
                data_dir=data_dir,
                cache_dir=cache_dir,
                local_date=local_date,
                poll_slot=poll_slot,
                strict_immutable=strict_immutable,
            )
            summary.liftradar_result = lr_res

        if include_weather:
            yesterday = local_date - timedelta(days=1)
            try:
                summary.weather_result = fetch_weather_range(
                    client,
                    registry,
                    data_dir=data_dir,
                    start_date=yesterday,
                    end_date=yesterday,
                    today_alpine=local_date,
                )
            except Exception as exc:  # noqa: BLE001 — isolate weather outage from lift/piste runs
                logger.error("Open-Meteo weather archival failed: %s", exc)
                summary.weather_result = WeatherSyncResult(errors=[str(exc)])

    if all_entity_frames:
        combined_entities = pl.concat(all_entity_frames, how="vertical").unique(
            subset=["entity_id"], keep="first"
        )
        ent_target = registry_entities_path(data_dir, local_date, poll_slot)
        summary.entities_file = write_immutable_parquet(
            combined_entities,
            ent_target,
            allow_collision_suffix=not strict_immutable,
            now_utc=now_utc,
        )
    else:
        build_dataframe([], ENTITIES_SCHEMA)

    connector_rows, sector_counts, views = verify_snapshot_with_duckdb(
        data_dir,
        snapshot_file=summary.intermaps_snapshot_file,
        entities_file=summary.entities_file,
    )
    summary.registered_views = views
    summary.verification_markdown = _format_verification_table(
        summary,
        connector_rows=connector_rows,
        sector_counts=sector_counts,
    )
    return summary
