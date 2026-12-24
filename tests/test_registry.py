"""Registry integrity tests enforcing the standard resort onboarding contract."""

from __future__ import annotations

from pathlib import Path

from alpine_lift_tracker.registry import (
    Destination,
    Registry,
    Sector,
    load_registry,
    validate_registry,
)


def test_live_resorts_yaml_passes_standard_contract() -> None:
    registry = load_registry(Path("config/resorts.yaml"))
    errors = validate_registry(registry, require_weather_coords=True)
    assert errors == [], f"Registry validation errors: {errors}"


def test_validate_registry_catches_missing_open_meteo_coords() -> None:
    bad = Registry(
        destinations=(
            Destination(
                destination_id="missing_coords",
                name="Missing Coords Resort",
                country="AT",
                region="Tyrol",
            ),
        ),
        sectors=(
            Sector(
                sector_id="missing_coords",
                destination_id="missing_coords",
                sector_name="Missing Coords",
                provider="intermaps",
                endpoint_slug_or_url="example",
            ),
        ),
    )
    errors = validate_registry(bad, require_weather_coords=True)
    assert any("missing required Open-Meteo fields" in e for e in errors)
    assert validate_registry(bad, require_weather_coords=False) == []
