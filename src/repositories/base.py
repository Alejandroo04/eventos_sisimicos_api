"""Repository interfaces as Protocols (PLAN 2 — SOLID/DIP).

Services depend on these abstractions, never on Motor/Mongo directly. This
inverts the dependency (DIP), enables test doubles, and lets the storage backend
change without touching business logic. Concrete implementations live in their
own modules and are added in later phases.
"""

from __future__ import annotations

from datetime import datetime
from typing import Protocol, runtime_checkable

from src.config.constants import MagnitudeBucket
from src.models.earthquake import Earthquake
from src.models.metric import MetricWindow
from src.models.report import HourlyReport


@runtime_checkable
class EarthquakeRepository(Protocol):
    """Persistence contract for earthquake events."""

    async def ensure_indexes(self) -> None: ...

    async def upsert(self, earthquake: Earthquake) -> bool:
        """Upsert by ``event_id``; return True if the event was newly inserted."""
        ...

    async def get_by_event_id(self, event_id: str) -> Earthquake | None: ...

    async def find(
        self,
        *,
        min_magnitude: float | None = None,
        max_magnitude: float | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        region: str | None = None,
        location: str | None = None,
        sort_by: str = "event_time",
        order: str = "desc",
        page: int = 1,
        page_size: int = 50,
    ) -> tuple[list[Earthquake], int]:
        """Return a page of matching events and the total count."""
        ...


@runtime_checkable
class MetricRepository(Protocol):
    """Persistence contract for hourly metrics windows."""

    async def ensure_indexes(self) -> None: ...

    async def upsert_increment(
        self,
        *,
        window: str,
        window_start: datetime,
        magnitude: float,
        bucket: MagnitudeBucket,
    ) -> None:
        """Atomically update a window (count/sum/max/min/bucket)."""
        ...

    async def get_window(self, window: str) -> MetricWindow | None: ...

    async def find(
        self,
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 24,
    ) -> list[MetricWindow]: ...


@runtime_checkable
class ReportRepository(Protocol):
    """Persistence contract for hourly reports (written by Airflow)."""

    async def ensure_indexes(self) -> None: ...

    async def upsert(self, report: HourlyReport) -> None:
        """Idempotent upsert by report window key."""
        ...

    async def get_by_date(self, report_date: str) -> HourlyReport | None: ...

    async def find(
        self,
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 24,
    ) -> list[HourlyReport]: ...
