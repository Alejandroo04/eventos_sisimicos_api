"""Integration: /metrics served from Redis cache-aside (PLAN 6.6 — L1).

Skipped automatically when MongoDB or Redis are not reachable. Uses an isolated
Redis DB index and overrides the cache/db dependencies (no app.state mutation).
"""

from __future__ import annotations

import os
import uuid
from datetime import UTC, datetime

import httpx
import pytest
import pytest_asyncio
import redis.asyncio as aioredis
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import PyMongoError
from src.api.cache import Cache
from src.api.deps import get_cache, get_db
from src.api.main import app
from src.config.constants import MagnitudeBucket
from src.models.earthquake import Earthquake
from src.repositories.metric_repository import MongoMetricRepository
from src.services.metrics_service import MetricsService
from src.services.processing_service import ProcessingService

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
REDIS_URL = os.environ.get("REDIS_URL_TEST", "redis://localhost:6379/15")


@pytest_asyncio.fixture
async def ctx():
    mongo_client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=1500, tz_aware=True)
    try:
        await mongo_client.admin.command("ping")
    except PyMongoError:
        mongo_client.close()
        pytest.skip(f"MongoDB not reachable at {MONGO_URI}")

    redis = aioredis.from_url(REDIS_URL, decode_responses=True)
    try:
        await redis.ping()
    except Exception:
        mongo_client.close()
        await redis.aclose()
        pytest.skip(f"Redis not reachable at {REDIS_URL}")
    await redis.flushdb()

    db = mongo_client[f"quipux_it_{uuid.uuid4().hex[:8]}"]
    metric_repo = MongoMetricRepository(db)
    await metric_repo.ensure_indexes()
    processing = ProcessingService(MetricsService(metric_repo))
    await processing.process_event(
        Earthquake(
            event_id="e1",
            magnitude=4.2,
            latitude=35.4,
            longitude=-120.1,
            event_time=datetime(2026, 6, 17, 10, 10, tzinfo=UTC),
        )
    )

    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_cache] = lambda: Cache(redis, ttl=60)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac, metric_repo

    app.dependency_overrides.clear()
    await mongo_client.drop_database(db.name)
    mongo_client.close()
    await redis.flushdb()
    await redis.aclose()


async def test_metrics_served_from_cache(ctx):
    ac, metric_repo = ctx

    first = (await ac.get("/metrics")).json()
    assert len(first) == 1

    # Mutate the DB after the first (cached) read.
    await metric_repo.upsert_increment(
        window="2030-01-01T00",
        window_start=datetime(2030, 1, 1, tzinfo=UTC),
        magnitude=5.0,
        bucket=MagnitudeBucket.MODERADO,
    )

    # Same key -> cache hit -> stale result (new window NOT visible).
    cached = (await ac.get("/metrics")).json()
    assert cached == first

    # Different key (limit) -> cache miss -> fresh result includes new window.
    fresh = (await ac.get("/metrics", params={"limit": 50})).json()
    windows = {w["window"] for w in fresh}
    assert "2030-01-01T00" in windows
