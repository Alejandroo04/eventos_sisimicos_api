"""Integration: FastAPI endpoints over a real MongoDB (PLAN 6.4).

Uses httpx ASGITransport and overrides the ``get_db`` dependency with a throwaway
test database. Skipped automatically when MongoDB is not reachable.
"""

from __future__ import annotations

import os
import uuid
from datetime import UTC, datetime

import httpx
import pytest
import pytest_asyncio
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import PyMongoError
from src.api.deps import get_db
from src.api.main import app
from src.models.earthquake import Earthquake
from src.repositories.earthquake_repository import MongoEarthquakeRepository
from src.repositories.metric_repository import MongoMetricRepository
from src.services.metrics_service import MetricsService
from src.services.processing_service import ProcessingService

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")


def _eq(event_id, mag, region, when) -> Earthquake:
    return Earthquake(
        event_id=event_id,
        magnitude=mag,
        location=f"10 km N of {region}",
        region=region,
        latitude=35.4,
        longitude=-120.1,
        event_time=when,
    )


SEED = [
    _eq("e1", 2.5, "California", datetime(2026, 6, 17, 10, 10, tzinfo=UTC)),
    _eq("e2", 5.5, "Alaska", datetime(2026, 6, 17, 10, 20, tzinfo=UTC)),
    _eq("e3", 4.1, "Chile", datetime(2026, 6, 17, 11, 5, tzinfo=UTC)),
    _eq("e4", None, "Nowhere", datetime(2026, 6, 17, 11, 10, tzinfo=UTC)),
]


@pytest_asyncio.fixture
async def client():
    mongo_client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=1500, tz_aware=True)
    try:
        await mongo_client.admin.command("ping")
    except PyMongoError:
        mongo_client.close()
        pytest.skip(f"MongoDB not reachable at {MONGO_URI}")

    db = mongo_client[f"quipux_it_{uuid.uuid4().hex[:8]}"]
    eq_repo = MongoEarthquakeRepository(db)
    metric_repo = MongoMetricRepository(db)
    await eq_repo.ensure_indexes()
    await metric_repo.ensure_indexes()
    processing = ProcessingService(MetricsService(metric_repo))
    for event in SEED:
        await eq_repo.upsert(event)
        await processing.process_event(event)

    app.dependency_overrides[get_db] = lambda: db
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac

    app.dependency_overrides.clear()
    await mongo_client.drop_database(db.name)
    mongo_client.close()


async def test_health_ok(client):
    r = await client.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok", "mongo": "up"}


async def test_list_earthquakes_pagination(client):
    r = await client.get("/earthquakes", params={"page_size": 2, "page": 1})
    assert r.status_code == 200
    body = r.json()
    assert body["total"] == 4
    assert body["page_size"] == 2
    assert body["pages"] == 2
    assert len(body["items"]) == 2


async def test_filter_by_min_magnitude(client):
    r = await client.get("/earthquakes", params={"min_magnitude": 5})
    body = r.json()
    assert body["total"] == 1
    assert body["items"][0]["event_id"] == "e2"


async def test_sort_by_magnitude_asc_excludes_null(client):
    # min_magnitude=0 excludes the null-magnitude event.
    r = await client.get(
        "/earthquakes", params={"min_magnitude": 0, "sort_by": "magnitude", "order": "asc"}
    )
    body = r.json()
    mags = [item["magnitude"] for item in body["items"]]
    assert mags == [2.5, 4.1, 5.5]


async def test_filter_by_region_substring(client):
    r = await client.get("/earthquakes", params={"region": "alas"})  # case-insensitive
    body = r.json()
    assert body["total"] == 1
    assert body["items"][0]["region"] == "Alaska"


async def test_get_earthquake_detail_and_404(client):
    ok = await client.get("/earthquakes/e3")
    assert ok.status_code == 200
    assert ok.json()["region"] == "Chile"

    missing = await client.get("/earthquakes/does-not-exist")
    assert missing.status_code == 404


async def test_invalid_sort_field_returns_422(client):
    r = await client.get("/earthquakes", params={"sort_by": "bogus"})
    assert r.status_code == 422


async def test_metrics_endpoint(client):
    r = await client.get("/metrics")
    assert r.status_code == 200
    windows = {w["window"]: w for w in r.json()}
    assert set(windows) == {"2026-06-17T10", "2026-06-17T11"}
    w10 = windows["2026-06-17T10"]
    assert w10["earthquake_count"] == 2
    assert w10["max_magnitude"] == 5.5
    assert w10["avg_magnitude"] == pytest.approx(4.0)  # (2.5 + 5.5) / 2

    single = await client.get("/metrics/2026-06-17T10")
    assert single.status_code == 200
    assert single.json()["earthquake_count"] == 2


async def test_reports_empty_and_404(client):
    listed = await client.get("/reports")
    assert listed.status_code == 200
    assert listed.json() == []

    missing = await client.get("/reports/2099-01-01T00")
    assert missing.status_code == 404
