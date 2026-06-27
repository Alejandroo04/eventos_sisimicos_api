"""Earthquake domain model + GeoJSON->domain transformation (PLAN 4.1 / 6.2).

The model owns its construction from a raw USGS feature (factory classmethod),
so the ingestion service stays thin and the transform is unit-testable on its
own. Watch the two classic USGS gotchas (PLAN 4.5):

* GeoJSON coordinates are ``[longitude, latitude, depth]`` (not lat/lon).
* ``time``/``updated`` are epoch **milliseconds**.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from src.utils.time import epoch_ms_to_datetime, utcnow


def extract_region(place: str | None) -> str | None:
    """Heuristic region from USGS ``place`` (PLAN 4.5.6).

    Takes the text after the last ``" of "`` (e.g. "20 km NW of California"
    -> "California"); falls back to the full ``place`` when there is no " of ".
    """
    if not place:
        return None
    marker = " of "
    idx = place.rfind(marker)
    if idx == -1:
        return place.strip()
    return place[idx + len(marker) :].strip() or place.strip()


class GeoPoint(BaseModel):
    """GeoJSON Point stored for the 2dsphere index: ``[longitude, latitude]``."""

    type: Literal["Point"] = "Point"
    coordinates: list[float]  # [longitude, latitude]


class Earthquake(BaseModel):
    """Internal earthquake document (transformed from USGS GeoJSON)."""

    model_config = ConfigDict(populate_by_name=True)

    event_id: str
    magnitude: float | None = None
    location: str | None = None
    region: str | None = None
    latitude: float
    longitude: float
    depth: float | None = None
    event_time: datetime
    geo: GeoPoint | None = None
    ingested_at: datetime = Field(default_factory=utcnow)
    updated_at: datetime | None = None

    @model_validator(mode="after")
    def _ensure_geo(self) -> Earthquake:
        """Derive ``geo`` from lat/lon so it is always consistent (2dsphere)."""
        if self.geo is None:
            self.geo = GeoPoint(coordinates=[self.longitude, self.latitude])
        return self

    @classmethod
    def from_feature(cls, feature: dict[str, Any]) -> Earthquake:
        """Build an :class:`Earthquake` from a raw USGS GeoJSON feature."""
        props = feature["properties"]
        # GeoJSON order: [longitude, latitude, depth]
        coords = feature["geometry"]["coordinates"]
        lon, lat = coords[0], coords[1]
        depth = coords[2] if len(coords) > 2 else None

        updated = props.get("updated")
        return cls(
            event_id=feature["id"],
            magnitude=props.get("mag"),
            location=props.get("place"),
            region=extract_region(props.get("place")),
            latitude=lat,
            longitude=lon,
            depth=depth,
            event_time=epoch_ms_to_datetime(props["time"]),
            updated_at=epoch_ms_to_datetime(updated) if updated is not None else None,
        )

    def to_mongo(self) -> dict[str, Any]:
        """Serialise for MongoDB (datetimes kept native for BSON encoding)."""
        return self.model_dump(exclude_none=False)
