"""Hourly metrics window model (PLAN 4.2).

One document per hourly window, updated incrementally with atomic operators.
``avg_magnitude`` is **derived on read** from ``sum_magnitude`` / ``earthquake_count``
to avoid float drift and race conditions (source of truth = sum + count).
"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, computed_field

from src.config.constants import empty_buckets


class MetricWindow(BaseModel):
    """A single hourly metrics window document."""

    model_config = ConfigDict(populate_by_name=True)

    window: str = Field(alias="_id")  # e.g. "2026-06-17T10" (also the Mongo _id)
    window_start: datetime
    earthquake_count: int = 0
    sum_magnitude: float = 0.0
    max_magnitude: float | None = None
    min_magnitude: float | None = None
    buckets: dict[str, int] = Field(default_factory=empty_buckets)

    @computed_field  # type: ignore[prop-decorator]
    @property
    def avg_magnitude(self) -> float | None:
        """Average magnitude derived in read (None when no events yet)."""
        if self.earthquake_count <= 0:
            return None
        return round(self.sum_magnitude / self.earthquake_count, 2)
