"""Integration: idempotent index creation against a real MongoDB (PLAN Fase 1).

Skipped automatically when MongoDB is not reachable, so the unit suite stays
green without infrastructure. Run MongoDB (``docker compose up mongodb``) and
set ``MONGO_URI`` (e.g. ``mongodb://localhost:27017``) to exercise it.
"""

from __future__ import annotations

import os
import uuid

import pytest
from motor.motor_asyncio import AsyncIOMotorClient
from pymongo.errors import PyMongoError
from src.database.indexes import INDEX_SPECS, ensure_indexes

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")


async def _make_db():
    client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=1500, tz_aware=True)
    try:
        await client.admin.command("ping")
    except PyMongoError:
        client.close()
        pytest.skip(f"MongoDB not reachable at {MONGO_URI}")
    db = client[f"quipux_it_{uuid.uuid4().hex[:8]}"]
    return client, db


async def test_ensure_indexes_is_idempotent():
    client, db = await _make_db()
    try:
        first = await ensure_indexes(db)
        # Second run must not fail and must keep the same index set.
        second = await ensure_indexes(db)
        assert first == second

        info = await db["earthquakes"].index_information()
        # _id_ (implicit) + the five declared earthquake indexes.
        expected = {"_id_"} | {m.document["name"] for m in INDEX_SPECS["earthquakes"]}
        assert expected.issubset(set(info))
        assert info["uniq_event_id"]["unique"] is True
    finally:
        await client.drop_database(db.name)
        client.close()
