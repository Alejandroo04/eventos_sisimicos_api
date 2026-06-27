"""Integration: ingestion dedup + revisions against a real MongoDB (PLAN 6.2).

Skipped automatically when MongoDB is not reachable. Uses a fake USGS client so
the test is deterministic and offline.
"""

from __future__ import annotations

import copy
import os
import uuid

import pytest
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import PyMongoError
from src.models.earthquake import Earthquake
from src.repositories.earthquake_repository import MongoEarthquakeRepository
from src.services.ingestion_service import IngestionService

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")


def _feature(event_id: str, mag, place: str, time_ms: int = 1750156200000) -> dict:
    return {
        "id": event_id,
        "properties": {"mag": mag, "place": place, "time": time_ms, "updated": time_ms},
        "geometry": {"type": "Point", "coordinates": [-120.1, 35.4, 10.0]},
    }


class FakeUSGSClient:
    """Returns a preset feature list; mutable between polls to test revisions."""

    def __init__(self, features: list[dict]) -> None:
        self.features = features

    async def fetch_features(self) -> list[dict]:
        return copy.deepcopy(self.features)

    async def aclose(self) -> None:  # pragma: no cover - interface parity
        pass


async def _make_db():
    client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=1500, tz_aware=True)
    try:
        await client.admin.command("ping")
    except PyMongoError:
        client.close()
        pytest.skip(f"MongoDB not reachable at {MONGO_URI}")
    return client, client[f"quipux_it_{uuid.uuid4().hex[:8]}"]


async def test_second_poll_does_not_duplicate():
    client, db = await _make_db()
    try:
        repo = MongoEarthquakeRepository(db)
        await repo.ensure_indexes()

        emitted: list[Earthquake] = []
        fake = FakeUSGSClient(
            [
                _feature("us1", 4.2, "10 km N of California"),
                _feature("us2", 5.1, "20 km S of Alaska"),
                _feature("us3", None, "Tiny event"),  # null mag is still stored
            ]
        )
        service = IngestionService(fake, repo, on_new_event=emitted.append)

        first = await service.run_once()
        assert (first.received, first.new, first.updated, first.errors) == (3, 3, 0, 0)

        second = await service.run_once()
        assert (second.received, second.new, second.updated, second.errors) == (3, 0, 3, 0)

        # No duplicates: exactly one document per unique event_id.
        assert await db["earthquakes"].count_documents({}) == 3
        # New events emitted only once (first poll).
        assert len(emitted) == 3
    finally:
        await client.drop_database(db.name)
        client.close()


async def test_revision_updates_in_place():
    client, db = await _make_db()
    try:
        repo = MongoEarthquakeRepository(db)
        await repo.ensure_indexes()
        fake = FakeUSGSClient([_feature("us1", 4.2, "10 km N of California")])
        service = IngestionService(fake, repo)

        await service.run_once()
        original = await db["earthquakes"].find_one({"event_id": "us1"})

        # USGS revises the magnitude in the next poll.
        fake.features[0]["properties"]["mag"] = 4.8
        stats = await service.run_once()

        assert (stats.new, stats.updated) == (0, 1)
        revised = await db["earthquakes"].find_one({"event_id": "us1"})
        assert revised["magnitude"] == 4.8
        # ingested_at is preserved on revision ($setOnInsert).
        assert revised["ingested_at"] == original["ingested_at"]
    finally:
        await client.drop_database(db.name)
        client.close()


async def test_malformed_feature_is_counted_as_error():
    client, db = await _make_db()
    try:
        repo = MongoEarthquakeRepository(db)
        await repo.ensure_indexes()
        bad = {"id": "broken", "properties": {}, "geometry": {}}  # missing time/coords
        fake = FakeUSGSClient([_feature("us1", 4.2, "10 km N of California"), bad])
        service = IngestionService(fake, repo)

        stats = await service.run_once()
        assert stats.new == 1
        assert stats.errors == 1
        assert await db["earthquakes"].count_documents({}) == 1
    finally:
        await client.drop_database(db.name)
        client.close()
