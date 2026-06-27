"""Hourly report model (PLAN 4.3).

One document per hourly window, written by the Airflow DAG. ``_id``/``window``
is the window key so the DAG upsert is idempotent (re-runs do not duplicate).
"""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field

from src.utils.time import utcnow


class HourlyReport(BaseModel):
    """A single hourly report document."""

    model_config = ConfigDict(populate_by_name=True)

    id: str = Field(alias="_id")  # window key, e.g. "2026-06-17T10"
    window: str
    report_date: datetime  # window start (UTC)
    total_events: int = 0
    average_magnitude: float | None = None
    max_magnitude: float | None = None
    top_locations: list[str] = Field(default_factory=list)
    generated_at: datetime = Field(default_factory=utcnow)
