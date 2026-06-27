"""MongoDB implementation of :class:`ReportRepository` (PLAN 4.3 / 6.5).

Reads are used by the API ``/reports`` endpoints; ``upsert`` is idempotent by the
window key (``_id``). The Airflow DAG writes reports with sync PyMongo, but this
async repository keeps a single contract for the rest of the app and tests.
"""

from __future__ import annotations

from datetime import datetime

from motor.motor_asyncio import AsyncIOMotorDatabase

from src.config.constants import COLLECTION_HOURLY_REPORTS
from src.database.indexes import report_index_models
from src.models.report import HourlyReport


class MongoReportRepository:
    """Concrete report repository backed by a Motor collection."""

    def __init__(self, db: AsyncIOMotorDatabase) -> None:
        self.collection = db[COLLECTION_HOURLY_REPORTS]

    async def ensure_indexes(self) -> None:
        await self.collection.create_indexes(report_index_models())

    async def upsert(self, report: HourlyReport) -> None:
        """Idempotent upsert by window key (``_id``)."""
        doc = report.model_dump(by_alias=True)
        await self.collection.replace_one({"_id": report.id}, doc, upsert=True)

    async def get_by_date(self, report_date: str) -> HourlyReport | None:
        doc = await self.collection.find_one({"_id": report_date})
        return HourlyReport(**doc) if doc else None

    async def find(
        self,
        *,
        start: datetime | None = None,
        end: datetime | None = None,
        limit: int = 24,
    ) -> list[HourlyReport]:
        query: dict = {}
        if start or end:
            date_filter: dict = {}
            if start:
                date_filter["$gte"] = start
            if end:
                date_filter["$lt"] = end
            query["report_date"] = date_filter

        cursor = self.collection.find(query).sort("report_date", -1).limit(limit)
        return [HourlyReport(**doc) async for doc in cursor]
