"""YAML resort registry loader matching Section 3A."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl
import yaml

from alpine_lift_tracker.schema import (
    DESTINATIONS_SCHEMA,
    SECTORS_SCHEMA,
    VALID_PROVIDERS,
    build_dataframe,
)


@dataclass(frozen=True)
class Destination:
    destination_id: str
    name: str
    country: str
    region: str
    total_piste_km_claimed: float | None = None
    base_elev_m: int | None = None
    top_elev_m: int | None = None
    pass_type: str = "linked"
    airport_hub: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    ridge_elev_m: int | None = None


@dataclass(frozen=True)
class Sector:
    sector_id: str
    destination_id: str
    sector_name: str
    provider: str
    endpoint_slug_or_url: str
    skiresort_com_slug: str | None = None
    liftradar_id: str | None = None
    priority_tier: str = "core"


@dataclass(frozen=True)
class EntityTag:
    entity_id: str
    name: str | None = None
    is_connector: bool | None = None
    is_highpoint: bool | None = None
    is_valley_run: bool | None = None


@dataclass(frozen=True)
class Registry:
    destinations: tuple[Destination, ...]
    sectors: tuple[Sector, ...]
    entity_tags: dict[str, EntityTag] = field(default_factory=dict)

    def sectors_for_provider(self, provider: str) -> list[Sector]:
        return [s for s in self.sectors if s.provider == provider]

    def destination_map(self) -> dict[str, Destination]:
        return {d.destination_id: d for d in self.destinations}

    def destinations_df(self) -> pl.DataFrame:
        rows = [
            {
                "destination_id": d.destination_id,
                "name": d.name,
                "country": d.country,
                "region": d.region,
                "total_piste_km_claimed": d.total_piste_km_claimed,
                "base_elev_m": d.base_elev_m,
                "top_elev_m": d.top_elev_m,
                "pass_type": d.pass_type,
                "airport_hub": d.airport_hub,
            }
            for d in self.destinations
        ]
        return build_dataframe(rows, DESTINATIONS_SCHEMA)

    def sectors_df(self) -> pl.DataFrame:
        rows = [
            {
                "sector_id": s.sector_id,
                "destination_id": s.destination_id,
                "sector_name": s.sector_name,
                "provider": s.provider,
                "endpoint_slug_or_url": s.endpoint_slug_or_url,
                "skiresort_com_slug": s.skiresort_com_slug,
                "liftradar_id": s.liftradar_id,
                "priority_tier": s.priority_tier,
            }
            for s in self.sectors
        ]
        return build_dataframe(rows, SECTORS_SCHEMA)


def load_registry(path: str | Path) -> Registry:
    """Load and parse config/resorts.yaml into typed registry objects."""
    raw: dict[str, Any] = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}

    destinations = tuple(
        Destination(
            destination_id=item["destination_id"],
            name=item["name"],
            country=item["country"],
            region=item["region"],
            total_piste_km_claimed=item.get("total_piste_km_claimed"),
            base_elev_m=item.get("base_elev_m"),
            top_elev_m=item.get("top_elev_m"),
            pass_type=item.get("pass_type", "linked"),
            airport_hub=item.get("airport_hub"),
            latitude=item.get("latitude"),
            longitude=item.get("longitude"),
            ridge_elev_m=item.get("ridge_elev_m"),
        )
        for item in raw.get("destinations", [])
    )

    sectors = tuple(
        Sector(
            sector_id=item["sector_id"],
            destination_id=item["destination_id"],
            sector_name=item["sector_name"],
            provider=item["provider"],
            endpoint_slug_or_url=item["endpoint_slug_or_url"],
            skiresort_com_slug=item.get("skiresort_com_slug"),
            liftradar_id=item.get("liftradar_id"),
            priority_tier=item.get("priority_tier", "core"),
        )
        for item in raw.get("sectors", [])
    )

    entity_tags: dict[str, EntityTag] = {}
    for entity_id, tag_data in (raw.get("entity_tags") or {}).items():
        tag_data = tag_data or {}
        entity_tags[entity_id] = EntityTag(
            entity_id=entity_id,
            name=tag_data.get("name"),
            is_connector=tag_data.get("is_connector"),
            is_highpoint=tag_data.get("is_highpoint"),
            is_valley_run=tag_data.get("is_valley_run"),
        )

    return Registry(
        destinations=destinations,
        sectors=sectors,
        entity_tags=entity_tags,
    )


def validate_registry(
    registry: Registry,
    *,
    require_weather_coords: bool = True,
) -> list[str]:
    """Validate registry integrity and standard onboarding fields (incl. Open-Meteo coords)."""
    errors: list[str] = []

    dest_ids: set[str] = set()
    for d in registry.destinations:
        if d.destination_id in dest_ids:
            errors.append(f"Duplicate destination_id: {d.destination_id}")
        dest_ids.add(d.destination_id)

        if require_weather_coords:
            if d.latitude is None or d.longitude is None or d.ridge_elev_m is None:
                errors.append(
                    f"Destination '{d.destination_id}' missing required Open-Meteo fields "
                    f"(latitude, longitude, ridge_elev_m)"
                )
            else:
                if not (43.0 <= d.latitude <= 49.0):
                    errors.append(
                        f"Destination '{d.destination_id}' latitude {d.latitude} outside Alps range [43, 49]"
                    )
                if not (5.0 <= d.longitude <= 17.0):
                    errors.append(
                        f"Destination '{d.destination_id}' longitude {d.longitude} outside Alps range [5, 17]"
                    )
                if d.ridge_elev_m <= 0:
                    errors.append(
                        f"Destination '{d.destination_id}' ridge_elev_m must be > 0, got {d.ridge_elev_m}"
                    )

    sector_ids: set[str] = set()
    for s in registry.sectors:
        if s.sector_id in sector_ids:
            errors.append(f"Duplicate sector_id: {s.sector_id}")
        sector_ids.add(s.sector_id)

        if s.destination_id not in dest_ids:
            errors.append(
                f"Sector '{s.sector_id}' references unknown destination_id '{s.destination_id}'"
            )
        if s.provider not in VALID_PROVIDERS:
            errors.append(
                f"Sector '{s.sector_id}' uses unsupported provider '{s.provider}'"
            )

    return errors
