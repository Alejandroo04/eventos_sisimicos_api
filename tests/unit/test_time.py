"""Time helpers: epoch parsing and hourly windows (PLAN 4.5 / utils)."""

from __future__ import annotations

from datetime import UTC, datetime

from src.utils.time import (
    epoch_ms_to_datetime,
    hour_window_key,
    hour_window_start,
    utcnow,
)


def test_epoch_ms_to_datetime_utc():
    dt = epoch_ms_to_datetime(1750156200000)
    assert dt == datetime(2025, 6, 17, 10, 30, tzinfo=UTC)
    assert dt.tzinfo is not None


def test_hour_window_start_floors_to_hour():
    dt = datetime(2026, 6, 17, 10, 30, 45, 123, tzinfo=UTC)
    assert hour_window_start(dt) == datetime(2026, 6, 17, 10, tzinfo=UTC)


def test_hour_window_key_format():
    dt = datetime(2026, 6, 17, 10, 30, tzinfo=UTC)
    assert hour_window_key(dt) == "2026-06-17T10"


def test_hour_window_start_assumes_utc_for_naive():
    naive = datetime(2026, 6, 17, 10, 30)
    assert hour_window_start(naive) == datetime(2026, 6, 17, 10, tzinfo=UTC)


def test_utcnow_is_timezone_aware():
    assert utcnow().tzinfo is not None
