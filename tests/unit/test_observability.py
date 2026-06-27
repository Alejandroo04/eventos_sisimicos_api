"""Observability: /internal/metrics endpoint + custom metric increments (L2)."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
from prometheus_client import REGISTRY
from src.api.main import app
from src.models.earthquake import Earthquake
from src.services.metrics_service import MetricsService
from src.services.processing_service import ProcessingService


class _NoopMetricRepo:
    async def ensure_indexes(self):  # pragma: no cover
        pass

    async def upsert_increment(self, **kwargs):
        return None

    async def get_window(self, window):  # pragma: no cover
        return None

    async def find(self, **kwargs):  # pragma: no cover
        return []


def _sample(name: str, labels: dict | None = None) -> float:
    return REGISTRY.get_sample_value(name, labels or {}) or 0.0


async def test_internal_metrics_endpoint_exposed():
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        resp = await ac.get("/internal/metrics")
    assert resp.status_code == 200
    assert "# HELP" in resp.text


async def test_processing_increments_metrics():
    processing = ProcessingService(MetricsService(_NoopMetricRepo()))

    before = _sample("events_processed_total")
    before_count = _sample("earthquake_magnitude_count")

    await processing.process_event(
        Earthquake(
            event_id="m1",
            magnitude=4.2,
            latitude=35.4,
            longitude=-120.1,
            event_time=datetime(2026, 6, 17, 10, 10, tzinfo=UTC),
        )
    )

    assert _sample("events_processed_total") == before + 1
    assert _sample("earthquake_magnitude_count") == before_count + 1
