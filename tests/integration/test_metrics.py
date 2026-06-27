"""Integration: incremental metrics against a real MongoDB (PLAN 4.2 / 6.3).

Skipped automatically when MongoDB is not reachable.
"""

from __future__ import annotations

import os
import uuid
from datetime import UTC, datetime

import pytest
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import PyMongoError
from src.models.earthquake import Earthquake
from src.repositories.metric_repository import MongoMetricRepository
from src.services.metrics_service import MetricsService
from src.services.processing_service import ProcessingService

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")


def _eq(event_id: str, magnitude, when: datetime) -> Earthquake:
    return Earthquake(
        event_id=event_id,
        magnitude=magnitude,
        latitude=35.4,
        longitude=-120.1,
        event_time=when,
    )


async def _make_db():
    client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=1500, tz_aware=True)
    try:
        await client.admin.command("ping")
    except PyMongoError:
        client.close()
        pytest.skip(f"MongoDB not reachable at {MONGO_URI}")
    return client, client[f"quipux_it_{uuid.uuid4().hex[:8]}"]


async def test_incremental_window_metrics():
    client, db = await _make_db()
    try:
        repo = MongoMetricRepository(db)
        await repo.ensure_indexes()
        processing = ProcessingService(MetricsService(repo))

        w10 = datetime(2026, 6, 17, 10, 30, tzinfo=UTC)
        for ev in [
            _eq("a", 4.2, w10),  # ligero
            _eq("b", 5.1, w10),  # moderado
            _eq("c", 2.0, w10),  # menor
            _eq("d", None, w10),  # skipped (null magnitude)
        ]:
            await processing.process_event(ev)

        window = await repo.get_window("2026-06-17T10")
        assert window is not None
        assert window.earthquake_count == 3
        assert window.sum_magnitude == pytest.approx(11.3)
        assert window.max_magnitude == 5.1
        assert window.min_magnitude == 2.0
        assert window.avg_magnitude == pytest.approx(3.77, abs=0.01)
        assert window.buckets["ligero"] == 1
        assert window.buckets["moderado"] == 1
        assert window.buckets["menor"] == 1
        assert window.buckets["micro"] == 0  # untouched bucket normalised to 0
    finally:
        await client.drop_database(db.name)
        client.close()


async def test_separate_windows_are_independent():
    client, db = await _make_db()
    try:
        repo = MongoMetricRepository(db)
        await repo.ensure_indexes()
        processing = ProcessingService(MetricsService(repo))

        await processing.process_event(_eq("a", 4.2, datetime(2026, 6, 17, 10, 5, tzinfo=UTC)))
        await processing.process_event(_eq("b", 6.5, datetime(2026, 6, 17, 11, 5, tzinfo=UTC)))

        assert await db["metrics"].count_documents({}) == 2
        w11 = await repo.get_window("2026-06-17T11")
        assert w11 is not None
        assert w11.earthquake_count == 1
        assert w11.buckets["fuerte"] == 1
    finally:
        await client.drop_database(db.name)
        client.close()
