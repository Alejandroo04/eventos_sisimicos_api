"""MongoDB implementation of :class:`MetricRepository` (PLAN 4.2 / 6.3).

Metrics are updated incrementally with atomic operators so "real-time" means
O(1) per event instead of recomputing the collection. ``sum_magnitude`` and
``earthquake_count`` are the source of truth; the average is derived on read.
"""

from __future__ import annotations

from datetime import datetime

from motor.motor_asyncio import AsyncIOMotorDatabase

from src.config.constants import COLLECTION_METRICS, MagnitudeBucket
from src.database.indexes import metric_index_models
from src.models.metric import MetricWindow


class MongoMetricRepository:
    """Concrete metrics repository backed by a Motor collection."""

    def __init__(self, db: AsyncIOMotorDatabase) -> None:
        self.collection = db[COLLECTION_METRICS]

    async def ensure_indexes(self) -> None:
        await self.collection.create_indexes(metric_index_models())

    async def upsert_increment(
        self,
        *,
        window: str,
        window_start: datetime,
        magnitude: float,
        bucket: MagnitudeBucket,
    ) -> None:
        """Atomically fold one event into its hourly window."""
        await self.collection.update_one(
            {"_id": window},
            {
                "$setOnInsert": {"window": window, "window_start": window_start},
                "$inc": {
                    "earthquake_count": 1,
                    "sum_magnitude": magnitude,
                    f"buckets.{bucket.value}": 1,
                },
                "$max": {"max_magnitude": magnitude},
                "$min": {"min_magnitude": magnitude},
            },
            upsert=True,
        )

    async def get_window(self, window: str) -> MetricWindow | None:
        doc = await self.collection.find_one({"_id": window})
        return MetricWindow(**doc) if doc else None

    async def find(
        self,
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 24,
    ) -> list[MetricWindow]:
        query: dict = {}
        if start or end:
            window_filter: dict = {}
            if start:
                window_filter["$gte"] = start
            if end:
                window_filter["$lt"] = end
            query["window_start"] = window_filter

        cursor = self.collection.find(query).sort("window_start", -1).limit(limit)
        return [MetricWindow(**doc) async for doc in cursor]
