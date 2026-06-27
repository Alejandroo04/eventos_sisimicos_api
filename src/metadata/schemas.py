"""API request/response schemas (PLAN 6.4).

Response models are separate from the domain/DB models and read from attributes
(``from_attributes=True``), so the persistence shape can evolve without changing
the public API contract.
"""

from __future__ import annotations

from datetime import datetime
from typing import Generic, TypeVar

from pydantic import BaseModel, ConfigDict

from src.models.earthquake import GeoPoint

T = TypeVar("T")


class EarthquakeOut(BaseModel):
    """Public representation of an earthquake event."""

    model_config = ConfigDict(from_attributes=True)

    event_id: str
    magnitude: float | None
    location: str | None
    region: str | None
    latitude: float
    longitude: float
    depth: float | None
    event_time: datetime
    geo: GeoPoint | None
    ingested_at: datetime
    updated_at: datetime | None


class MetricOut(BaseModel):
    """Public representation of an hourly metrics window."""

    model_config = ConfigDict(from_attributes=True)

    window: str
    window_start: datetime
    earthquake_count: int
    sum_magnitude: float
    avg_magnitude: float | None
    max_magnitude: float | None
    min_magnitude: float | None
    buckets: dict[str, int]


class ReportOut(BaseModel):
    """Public representation of an hourly report."""

    model_config = ConfigDict(from_attributes=True)

    window: str
    report_date: datetime
    total_events: int
    average_magnitude: float | None
    max_magnitude: float | None
    top_locations: list[str]
    generated_at: datetime


class Page(BaseModel, Generic[T]):
    """Generic paginated response (PLAN 6.4)."""

    items: list[T]
    total: int
    page: int
    page_size: int
    pages: int

    @classmethod
    def build(cls, items: list[T], total: int, page: int, page_size: int) -> Page[T]:
        pages = (total + page_size - 1) // page_size if page_size else 0
        return cls(items=items, total=total, page=page, page_size=page_size, pages=pages)


class HealthOut(BaseModel):
    """Liveness/readiness response."""

    status: str
    mongo: str
