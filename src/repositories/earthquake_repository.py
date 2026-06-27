"""MongoDB implementation of :class:`EarthquakeRepository` (PLAN 2 / 6.2).

Dedup and revisions are handled by a single ``upsert`` keyed on ``event_id``
(unique index). ``$set`` applies the latest values (USGS revises ``mag``/``place``),
while ``$setOnInsert`` keeps ``ingested_at`` at first-seen time. A returned
``upserted_id`` means the event is new and should be emitted downstream.
"""

from __future__ import annotations

from motor.motor_asyncio import AsyncIOMotorDatabase

from src.config.constants import COLLECTION_EARTHQUAKES
from src.database.indexes import earthquake_index_models
from src.models.earthquake import Earthquake


class MongoEarthquakeRepository:
    """Concrete earthquake repository backed by a Motor collection."""

    def __init__(self, db: AsyncIOMotorDatabase) -> None:
        self.collection = db[COLLECTION_EARTHQUAKES]

    async def ensure_indexes(self) -> None:
        await self.collection.create_indexes(earthquake_index_models())

    async def upsert(self, earthquake: Earthquake) -> bool:
        """Upsert by ``event_id``; return True if newly inserted (new event)."""
        doc = earthquake.to_mongo()
        ingested_at = doc.pop("ingested_at")  # first-seen, only on insert
        result = await self.collection.update_one(
            {"event_id": earthquake.event_id},
            {"$set": doc, "$setOnInsert": {"ingested_at": ingested_at}},
            upsert=True,
        )
        return result.upserted_id is not None

    async def get_by_event_id(self, event_id: str) -> Earthquake | None:
        doc = await self.collection.find_one({"event_id": event_id})
        return Earthquake(**doc) if doc else None
