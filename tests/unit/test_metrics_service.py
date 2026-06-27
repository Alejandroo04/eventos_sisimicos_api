"""MetricsService: window + bucket computation with a fake repo (PLAN 6.3)."""

from __future__ import annotations

from datetime import UTC, datetime

from src.config.constants import MagnitudeBucket
from src.models.earthquake import Earthquake
from src.services.metrics_service import MetricsService


class FakeMetricRepository:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    async def ensure_indexes(self) -> None:  # pragma: no cover
        pass

    async def upsert_increment(self, *, window, window_start, magnitude, bucket) -> None:
        self.calls.append(
            {
                "window": window,
                "window_start": window_start,
                "magnitude": magnitude,
                "bucket": bucket,
            }
        )

    async def get_window(self, window):  # pragma: no cover
        return None

    async def find(self, **kwargs):  # pragma: no cover
        return []


def _eq(magnitude, when: datetime) -> Earthquake:
    return Earthquake(
        event_id="e1",
        magnitude=magnitude,
        latitude=35.4,
        longitude=-120.1,
        event_time=when,
    )


async def test_record_computes_window_and_bucket():
    repo = FakeMetricRepository()
    service = MetricsService(repo)

    await service.record(_eq(4.2, datetime(2026, 6, 17, 10, 30, tzinfo=UTC)))

    assert len(repo.calls) == 1
    call = repo.calls[0]
    assert call["window"] == "2026-06-17T10"
    assert call["window_start"] == datetime(2026, 6, 17, 10, tzinfo=UTC)
    assert call["magnitude"] == 4.2
    assert call["bucket"] == MagnitudeBucket.LIGERO


async def test_record_skips_null_magnitude():
    repo = FakeMetricRepository()
    service = MetricsService(repo)

    await service.record(_eq(None, datetime(2026, 6, 17, 10, 30, tzinfo=UTC)))

    assert repo.calls == []
