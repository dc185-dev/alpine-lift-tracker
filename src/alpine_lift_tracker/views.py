"""DuckDB SQL analytical views (Section 4) and optional local database builder."""

from __future__ import annotations

from pathlib import Path

import duckdb

from alpine_lift_tracker.registry import load_registry


def _has_glob_matches(base: Path, pattern: str) -> bool:
    return any(base.glob(pattern))


def register_views(con: duckdb.DuckDBPyConnection, data_dir: Path) -> list[str]:
    """Register Section 4 analytical SQL views over partitioned Parquet files."""
    data_dir = Path(data_dir).resolve()
    registered: list[str] = []

    if _has_glob_matches(data_dir, "*/*/*.parquet"):
        glob_str = (data_dir / "*" / "*" / "*.parquet").as_posix()
        con.execute(
            f"""
            CREATE OR REPLACE VIEW daily_status_snapshots AS
            SELECT * FROM read_parquet('{glob_str}', union_by_name=true);
            """
        )
        registered.append("daily_status_snapshots")

        con.execute(
            """
            CREATE OR REPLACE VIEW open_probability_by_week AS
            SELECT
                entity_id,
                EXTRACT(week FROM local_date) AS iso_week,
                COUNT(*) FILTER (
                    WHERE normalized_status = 'open'
                      AND poll_slot IN ('morning_1000', 'midday_1230')
                ) * 1.0 / NULLIF(COUNT(*), 0) AS open_probability,
                COUNT(*) AS observations
            FROM daily_status_snapshots
            GROUP BY entity_id, iso_week;
            """
        )
        registered.append("open_probability_by_week")

        con.execute(
            """
            CREATE OR REPLACE VIEW wind_hold_rate AS
            WITH morning_states AS (
                SELECT local_date, entity_id, normalized_status AS status_am
                FROM daily_status_snapshots
                WHERE poll_slot = 'morning_1000'
            ),
            afternoon_states AS (
                SELECT local_date, entity_id, normalized_status AS status_pm
                FROM daily_status_snapshots
                WHERE poll_slot IN ('midday_1230', 'afternoon_1500')
            )
            SELECT
                m.entity_id,
                COUNT(*) FILTER (
                    WHERE m.status_am = 'open'
                      AND a.status_pm IN ('wind_hold', 'closed')
                ) * 1.0 / NULLIF(COUNT(*) FILTER (WHERE m.status_am = 'open'), 0)
                    AS intraday_hold_frequency
            FROM morning_states m
            JOIN afternoon_states a
              ON m.local_date = a.local_date AND m.entity_id = a.entity_id
            GROUP BY m.entity_id;
            """
        )
        registered.append("wind_hold_rate")

    metrics_globs: list[str] = []
    for sub in ("liftradar", "open_piste"):
        base = data_dir / sub / "metrics"
        if base.exists() and _has_glob_matches(base, "*/*/*.parquet"):
            metrics_globs.append(f"'{(base / '*' / '*' / '*.parquet').as_posix()}'")

    if metrics_globs:
        globs_sql = ", ".join(metrics_globs)
        con.execute(
            f"""
            CREATE OR REPLACE VIEW daily_resort_metrics AS
            SELECT * FROM read_parquet([{globs_sql}], union_by_name=true);
            """
        )
        registered.append("daily_resort_metrics")

        con.execute(
            """
            CREATE OR REPLACE VIEW valley_run_open_rate AS
            SELECT
                sector_id,
                EXTRACT(week FROM local_date) AS iso_week,
                AVG(CASE WHEN valley_run_status = 'open' THEN 1.0 ELSE 0.0 END)
                    AS valley_run_open_rate
            FROM daily_resort_metrics
            GROUP BY sector_id, iso_week;
            """
        )
        registered.append("valley_run_open_rate")

    weather_base = data_dir / "weather" / "hourly"
    if weather_base.exists() and _has_glob_matches(weather_base, "*/*/*.parquet"):
        weather_glob = (weather_base / "*" / "*" / "*.parquet").as_posix()
        # Prefer richer rows (non-null weather_code / visibility_m) when suffixed
        # immutable backfills coexist with an earlier minimal file.
        con.execute(
            f"""
            CREATE OR REPLACE VIEW weather_hourly AS
            SELECT * EXCLUDE (_rn)
            FROM (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY local_date, local_time, destination_id
                        ORDER BY
                            (CASE WHEN weather_code IS NOT NULL THEN 1 ELSE 0 END) DESC,
                            (CASE WHEN visibility_m IS NOT NULL THEN 1 ELSE 0 END) DESC,
                            filename DESC
                    ) AS _rn
                FROM read_parquet('{weather_glob}', union_by_name=true, filename=true)
            )
            WHERE _rn = 1;
            """
        )
        registered.append("weather_hourly")

        con.execute(
            """
            CREATE OR REPLACE VIEW weather_daily_ski_hours AS
            SELECT
                local_date,
                destination_id,
                MAX(wind_speed_kmh) FILTER (
                    WHERE EXTRACT(hour FROM local_time) BETWEEN 8 AND 16
                ) AS ridge_wind_max_kmh,
                MAX(wind_gust_kmh) FILTER (
                    WHERE EXTRACT(hour FROM local_time) BETWEEN 8 AND 16
                ) AS ridge_gust_max_kmh,
                ARG_MAX(wind_dir_deg, wind_gust_kmh) FILTER (
                    WHERE EXTRACT(hour FROM local_time) BETWEEN 8 AND 16
                ) AS wind_dir_at_max_gust_deg,
                MIN(temp_c) FILTER (
                    WHERE EXTRACT(hour FROM local_time) BETWEEN 8 AND 16
                ) AS temp_top_min_c,
                MAX(temp_c) FILTER (
                    WHERE EXTRACT(hour FROM local_time) BETWEEN 8 AND 16
                ) AS temp_top_max_c,
                MAX(freezing_level_m) FILTER (
                    WHERE EXTRACT(hour FROM local_time) BETWEEN 8 AND 16
                ) AS freezing_level_max_m,
                ROUND(SUM(COALESCE(snowfall_cm, 0.0)), 2) AS snowfall_24h_cm,
                ROUND(SUM(COALESCE(rain_mm, 0.0)), 2) AS rain_24h_mm,
                MAX(snow_depth_m) AS snow_depth_max_m,
                MIN(visibility_m) FILTER (
                    WHERE EXTRACT(hour FROM local_time) BETWEEN 8 AND 16
                ) AS visibility_min_m,
                ROUND(AVG(cloud_cover_pct) FILTER (
                    WHERE EXTRACT(hour FROM local_time) BETWEEN 8 AND 16
                ), 1) AS cloud_cover_avg_pct,
                MAX(shortwave_rad_wm2) FILTER (
                    WHERE EXTRACT(hour FROM local_time) BETWEEN 8 AND 16
                ) AS shortwave_rad_max_wm2,
                ROUND(AVG(rel_humidity_pct) FILTER (
                    WHERE EXTRACT(hour FROM local_time) BETWEEN 8 AND 16
                ), 1) AS rel_humidity_avg_pct
            FROM weather_hourly
            GROUP BY local_date, destination_id;
            """
        )
        registered.append("weather_daily_ski_hours")

    return registered


def build_local_duckdb(
    data_dir: Path,
    db_path: Path,
    *,
    config_path: Path = Path("config/resorts.yaml"),
) -> list[str]:
    """Create or rebuild a local gitignored DuckDB file with registry tables and SQL views."""
    db_path = Path(db_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path))
    try:
        if config_path.exists():
            registry = load_registry(config_path)
            dest_df = registry.destinations_df()
            sec_df = registry.sectors_df()
            con.register("_dest_tmp", dest_df)
            con.execute("CREATE OR REPLACE TABLE destinations AS SELECT * FROM _dest_tmp;")
            con.register("_sec_tmp", sec_df)
            con.execute("CREATE OR REPLACE TABLE sectors AS SELECT * FROM _sec_tmp;")

        registry_dir = Path(data_dir) / "registry"
        if registry_dir.exists() and any(registry_dir.glob("*_entities.parquet")):
            ent_glob = (registry_dir.resolve() / "*_entities.parquet").as_posix()
            con.execute(
                f"""
                CREATE OR REPLACE VIEW entities AS
                SELECT DISTINCT * FROM read_parquet('{ent_glob}', union_by_name=true);
                """
            )

        return register_views(con, data_dir)
    finally:
        con.close()
