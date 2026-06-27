"""Async MongoDB client (Motor) as a process-wide singleton (PLAN 2 / 6.4).

A single :class:`AsyncIOMotorClient` per process means one shared connection
pool ("gestión eficiente de conexiones"). The ``lifespan`` context manager wires
connect/close into FastAPI and the worker entrypoints.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from motor.motor_asyncio import (
    AsyncIOMotorClient,
    AsyncIOMotorCollection,
    AsyncIOMotorDatabase,
)

from src.config.logging import get_logger
from src.config.settings import Settings, get_settings

logger = get_logger(__name__)


class MongoManager:
    """Holds the singleton Motor client and the active database handle."""

    def __init__(self) -> None:
        self._client: AsyncIOMotorClient | None = None
        self._db: AsyncIOMotorDatabase | None = None

    def connect(self, settings: Settings | None = None) -> AsyncIOMotorDatabase:
        """Create the Motor client (idempotent) and return the database."""
        if self._client is None:
            settings = settings or get_settings()
            self._client = AsyncIOMotorClient(
                settings.mongo_uri,
                tz_aware=True,
                serverSelectionTimeoutMS=5000,
            )
            self._db = self._client[settings.mongo_db]
            logger.info("mongo_connected", db=settings.mongo_db)
        assert self._db is not None
        return self._db

    def close(self) -> None:
        """Close the Motor client and clear the singleton state."""
        if self._client is not None:
            self._client.close()
            self._client = None
            self._db = None
            logger.info("mongo_closed")

    @property
    def db(self) -> AsyncIOMotorDatabase:
        """Return the active database, connecting lazily if needed."""
        if self._db is None:
            return self.connect()
        return self._db

    @property
    def client(self) -> AsyncIOMotorClient:
        """Return the active Motor client (connecting lazily if needed)."""
        if self._client is None:
            self.connect()
        assert self._client is not None
        return self._client

    def get_collection(self, name: str) -> AsyncIOMotorCollection:
        """Return a collection handle from the active database."""
        return self.db[name]

    async def ping(self) -> bool:
        """Liveness check used by ``/health`` (PLAN 6.4)."""
        await self.client.admin.command("ping")
        return True


# Process-wide singleton.
mongo = MongoManager()


@asynccontextmanager
async def mongo_lifespan(settings: Settings | None = None) -> AsyncIterator[AsyncIOMotorDatabase]:
    """Connect on enter, close on exit. Used by FastAPI lifespan and workers."""
    db = mongo.connect(settings)
    try:
        yield db
    finally:
        mongo.close()
