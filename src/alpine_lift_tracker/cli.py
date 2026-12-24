"""Command-line interface for alpine-lift-tracker."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

from alpine_lift_tracker.adapters.open_meteo import fetch_weather_range
from alpine_lift_tracker.http_client import PoliteHttpClient
from alpine_lift_tracker.pipeline import run_pipeline, verify_snapshot_with_duckdb
from alpine_lift_tracker.registry import load_registry
from alpine_lift_tracker.storage import TZ_ALPINE
from alpine_lift_tracker.views import build_local_duckdb


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="alpine-lift-tracker",
        description="Alpine ski resort lift & piste status ingestion pipeline.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging verbosity (default: INFO).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run", help="Run Phase 1 & Phase 2 ingestion pipeline.")
    run_p.add_argument(
        "--slot",
        default="auto",
        choices=["auto", "morning_1000", "midday_1230", "afternoon_1500", "manual"],
        help="Poll slot override (default: auto from Europe/Zurich time).",
    )
    run_p.add_argument(
        "--skip-tier-b",
        action="store_true",
        help="Skip Tier B (open-piste & LiftRadar) ingestion.",
    )
    run_p.add_argument(
        "--skip-weather",
        action="store_true",
        help="Skip daily Open-Meteo hourly ridge-weather archival.",
    )
    run_p.add_argument(
        "--strict-immutable",
        action="store_true",
        help="Raise FileExistsError instead of appending a UTC suffix on slot collision.",
    )
    run_p.add_argument("--config", type=Path, default=Path("config/resorts.yaml"))
    run_p.add_argument("--data-dir", type=Path, default=Path("data"))
    run_p.add_argument("--cache-dir", type=Path, default=Path(".cache"))
    run_p.add_argument(
        "--summary-file",
        type=Path,
        default=None,
        help="Optional path to append Markdown summary (e.g. $GITHUB_STEP_SUMMARY).",
    )

    ver_p = sub.add_parser("verify", help="Verify latest Parquet snapshot via DuckDB.")
    ver_p.add_argument("--data-dir", type=Path, default=Path("data"))

    db_p = sub.add_parser("build-db", help="Build an optional local DuckDB database.")
    db_p.add_argument("--data-dir", type=Path, default=Path("data"))
    db_p.add_argument("--config", type=Path, default=Path("config/resorts.yaml"))
    db_p.add_argument("--db-path", type=Path, default=Path("local.duckdb"))

    wx_p = sub.add_parser(
        "fetch-weather",
        help="Fetch immutable Open-Meteo hourly ridge-level weather Parquet files.",
    )
    wx_p.add_argument("--start", type=date.fromisoformat, default=None)
    wx_p.add_argument("--end", type=date.fromisoformat, default=None)
    wx_p.add_argument("--config", type=Path, default=Path("config/resorts.yaml"))
    wx_p.add_argument("--data-dir", type=Path, default=Path("data"))
    wx_p.add_argument("--cache-dir", type=Path, default=Path(".cache"))
    wx_p.add_argument(
        "--force-suffix",
        action="store_true",
        help="Write a suffixed Parquet file even if that date already exists.",
    )

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    if args.command == "run":
        summary = run_pipeline(
            config_path=args.config,
            data_dir=args.data_dir,
            cache_dir=args.cache_dir,
            slot=args.slot,
            include_tier_b=not args.skip_tier_b,
            include_weather=not args.skip_weather,
            strict_immutable=args.strict_immutable,
        )
        print(summary.verification_markdown)
        if args.summary_file is not None:
            args.summary_file.parent.mkdir(parents=True, exist_ok=True)
            with args.summary_file.open("a", encoding="utf-8") as fh:
                fh.write(summary.verification_markdown + "\n")

        # Return non-zero only if ALL Intermaps sectors failed AND no snapshot was written.
        intermaps_failed = all(r.error is not None for r in summary.intermaps_results)
        if summary.intermaps_results and intermaps_failed:
            print("All Intermaps sectors failed.", file=sys.stderr)
            return 1
        return 0

    if args.command == "verify":
        auen_row, counts, views = verify_snapshot_with_duckdb(args.data_dir)
        print(f"Registered views: {views}")
        print(f"Auenfeldjet: {auen_row}")
        for row in counts:
            print(row)
        return 0

    if args.command == "build-db":
        views = build_local_duckdb(
            args.data_dir,
            args.db_path,
            config_path=args.config,
        )
        print(f"Built {args.db_path} with views: {views}")
        return 0

    if args.command == "fetch-weather":
        yesterday = datetime.now(TZ_ALPINE).date() - timedelta(days=1)
        start_d = args.start or yesterday
        end_d = args.end or start_d
        registry = load_registry(args.config)
        with PoliteHttpClient(cache_dir=args.cache_dir) as client:
            res = fetch_weather_range(
                client,
                registry,
                data_dir=args.data_dir,
                start_date=start_d,
                end_date=end_d,
                allow_collision_suffix=args.force_suffix,
            )
        print(
            f"Open-Meteo weather ({start_d.isoformat()}..{end_d.isoformat()}): "
            f"written={res.dates_written} ({res.rows_written} rows), "
            f"skipped={res.dates_skipped}, errors={res.errors}"
        )
        for p in res.files_written:
            print(f"  - {p.as_posix()}")
        return 1 if res.errors and not res.files_written and not res.dates_skipped else 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
