"""MongoDB implementation of :class:`EarthquakeRepository` (PLAN 2 / 6.2).

Dedup and revisions are handled by a single ``upsert`` keyed on ``event_id``
(unique index). ``$set`` applies the latest values (USGS revises ``mag``/``place``),
while ``$setOnInsert`` keeps ``ingested_at`` at first-seen time. A returned
``upserted_id`` means the event is new and should be emitted downstream.
"""

from __future__ import annotations

import re
from datetime import datetime

from motor.motor_asyncio import AsyncIOMotorDatabase

from src.config.constants import COLLECTION_EARTHQUAKES
from src.database.indexes import earthquake_index_models
from src.models.earthquake import Earthquake

_SORTABLE = {"event_time", "magnitude"}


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

    async def find(
        self,
        *,
        min_magnitude: float | None = None,
        max_magnitude: float | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        region: str | None = None,
        location: str | None = None,
        sort_by: str = "event_time",
        order: str = "desc",
        page: int = 1,
        page_size: int = 50,
    ) -> tuple[list[Earthquake], int]:
        """Return a page of matching events (newest first by default) + total."""
        query: dict = {}

        magnitude_filter: dict = {}
        if min_magnitude is not None:
            magnitude_filter["$gte"] = min_magnitude
        if max_magnitude is not None:
            magnitude_filter["$lte"] = max_magnitude
        if magnitude_filter:
            query["magnitude"] = magnitude_filter

        time_filter: dict = {}
        if start_time is not None:
            time_filter["$gte"] = start_time
        if end_time is not None:
            time_filter["$lt"] = end_time
        if time_filter:
            query["event_time"] = time_filter

        # Case-insensitive substring match (escaped to avoid regex injection).
        if region:
            query["region"] = {"$regex": re.escape(region), "$options": "i"}
        if location:
            query["location"] = {"$regex": re.escape(location), "$options": "i"}

        sort_field = sort_by if sort_by in _SORTABLE else "event_time"
        sort_dir = 1 if order == "asc" else -1
        skip = max(0, (page - 1) * page_size)

        total = await self.collection.count_documents(query)
        cursor = self.collection.find(query).sort(sort_field, sort_dir).skip(skip).limit(page_size)
        items = [Earthquake(**doc) async for doc in cursor]
        return items, total
