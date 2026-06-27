"""Time helpers: UTC now, USGS epoch parsing and hourly window utilities.

Centralised here so that ingestion, processing and reporting share a single,
tested definition of "the hourly window" (avoids drift between services).
"""

from __future__ import annotations

from datetime import UTC, datetime

WINDOW_FORMAT = "%Y-%m-%dT%H"  # e.g. "2026-06-17T10"


def utcnow() -> datetime:
    """Timezone-aware current time in UTC."""
    return datetime.now(UTC)


def epoch_ms_to_datetime(epoch_ms: int | float) -> datetime:
    """Convert USGS epoch milliseconds to a timezone-aware UTC datetime.

    USGS ``time``/``updated`` come as epoch **milliseconds** (gotcha 4.5.2).
    """
    return datetime.fromtimestamp(epoch_ms / 1000, tz=UTC)


def hour_window_start(dt: datetime) -> datetime:
    """Floor a datetime to the start of its hour (UTC), keeping tz-awareness."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).replace(minute=0, second=0, microsecond=0)


def hour_window_key(dt: datetime) -> str:
    """Return the hourly window key used as ``_id`` in metrics/reports.

    Example: ``2026-06-17T10:30:00Z`` -> ``"2026-06-17T10"``.
    """
    return hour_window_start(dt).strftime(WINDOW_FORMAT)
