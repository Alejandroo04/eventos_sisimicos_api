"""MetricWindow model: derived average + Mongo _id aliasing (PLAN 4.2)."""

from __future__ import annotations

from datetime import UTC, datetime

from src.models.metric import MetricWindow


def test_avg_magnitude_is_derived():
    m = MetricWindow(
        _id="2026-06-17T10",
        window_start=datetime(2026, 6, 17, 10, tzinfo=UTC),
        earthquake_count=4,
        sum_magnitude=15.2,
    )
    assert m.window == "2026-06-17T10"
    assert m.avg_magnitude == 3.8  # 15.2 / 4


def test_avg_magnitude_none_when_empty():
    m = MetricWindow(
        _id="2026-06-17T11",
        window_start=datetime(2026, 6, 17, 11, tzinfo=UTC),
    )
    assert m.avg_magnitude is None
    assert m.earthquake_count == 0


def test_buckets_default_initialised():
    m = MetricWindow(
        _id="2026-06-17T12",
        window_start=datetime(2026, 6, 17, 12, tzinfo=UTC),
    )
    assert m.buckets["micro"] == 0
    assert set(m.buckets) == {"micro", "menor", "ligero", "moderado", "fuerte", "mayor"}
