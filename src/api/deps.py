"""FastAPI dependency injection (PLAN 6.4 — SOLID/DIP).

Routes depend on repository *interfaces* resolved here from the request-scoped
database handle. Tests override :func:`get_db` to swap in a test database.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import Depends, Request
from motor.motor_asyncio import AsyncIOMotorDatabase

from src.api.cache import Cache
from src.repositories.base import (
    EarthquakeRepository,
    MetricRepository,
    ReportRepository,
)
from src.repositories.earthquake_repository import MongoEarthquakeRepository
from src.repositories.metric_repository import MongoMetricRepository
from src.repositories.report_repository import MongoReportRepository


def get_db(request: Request) -> AsyncIOMotorDatabase:
    """Return the Motor database set on app state during lifespan."""
    return request.app.state.db


DbDep = Annotated[AsyncIOMotorDatabase, Depends(get_db)]


def get_earthquake_repository(db: DbDep) -> EarthquakeRepository:
    return MongoEarthquakeRepository(db)


def get_metric_repository(db: DbDep) -> MetricRepository:
    return MongoMetricRepository(db)


def get_report_repository(db: DbDep) -> ReportRepository:
    return MongoReportRepository(db)


def get_cache(request: Request) -> Cache:
    """Return a cache bound to the app's Redis client (no-op if unavailable)."""
    redis = getattr(request.app.state, "redis", None)
    ttl = getattr(request.app.state, "cache_ttl", 45)
    return Cache(redis, ttl)


EarthquakeRepoDep = Annotated[EarthquakeRepository, Depends(get_earthquake_repository)]
MetricRepoDep = Annotated[MetricRepository, Depends(get_metric_repository)]
ReportRepoDep = Annotated[ReportRepository, Depends(get_report_repository)]
CacheDep = Annotated[Cache, Depends(get_cache)]
