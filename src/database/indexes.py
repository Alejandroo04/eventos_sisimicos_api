"""Idempotent index creation (PLAN 4.1 / 4.2 / 4.3).

Index specs are pure functions (no I/O) so they can be unit-tested without a
database. ``ensure_indexes`` applies them via ``create_indexes``, which is
idempotent: existing indexes (matched by name) are left untouched.
"""

from __future__ import annotations

from motor.motor_asyncio import AsyncIOMotorDatabase
from pymongo import ASCENDING, DESCENDING, GEOSPHERE, IndexModel

from src.config.constants import (
    COLLECTION_EARTHQUAKES,
    COLLECTION_HOURLY_REPORTS,
    COLLECTION_METRICS,
)
from src.config.logging import get_logger

logger = get_logger(__name__)


def earthquake_index_models() -> list[IndexModel]:
    """Indexes for ``earthquakes`` (PLAN 4.1)."""
    return [
        # Dedup + idempotent upsert by event_id.
        IndexModel([("event_id", ASCENDING)], name="uniq_event_id", unique=True),
        # Most common access: range/sort by time (descending).
        IndexModel([("event_time", DESCENDING)], name="event_time_desc"),
        # Filter/sort by magnitude.
        IndexModel([("magnitude", ASCENDING)], name="magnitude_asc"),
        # Temporal filter + magnitude threshold/sort.
        IndexModel(
            [("event_time", DESCENDING), ("magnitude", ASCENDING)],
            name="event_time_magnitude",
        ),
        # Geospatial queries.
        IndexModel([("geo", GEOSPHERE)], name="geo_2dsphere"),
    ]


def metric_index_models() -> list[IndexModel]:
    """Indexes for ``metrics`` (PLAN 4.2). ``_id`` is the window (direct access)."""
    return [
        IndexModel([("window_start", ASCENDING)], name="window_start_asc"),
    ]


def report_index_models() -> list[IndexModel]:
    """Indexes for ``hourly_reports`` (PLAN 4.3). ``_id`` provides idempotency."""
    return [
        IndexModel([("report_date", ASCENDING)], name="report_date_asc"),
    ]


INDEX_SPECS: dict[str, list[IndexModel]] = {
    COLLECTION_EARTHQUAKES: earthquake_index_models(),
    COLLECTION_METRICS: metric_index_models(),
    COLLECTION_HOURLY_REPORTS: report_index_models(),
}


async def ensure_indexes(db: AsyncIOMotorDatabase) -> dict[str, list[str]]:
    """Create all indexes idempotently. Returns created index names per collection."""
    created: dict[str, list[str]] = {}
    for collection_name, models in INDEX_SPECS.items():
        names = await db[collection_name].create_indexes(models)
        created[collection_name] = names
        logger.info("indexes_ensured", collection=collection_name, indexes=names)
    return created
