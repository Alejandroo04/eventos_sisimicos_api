"""Redis cache-aside helper (PLAN 2 / 6.6 — L1).

Short-TTL cache for hot read endpoints (``/metrics``, ``/reports``). Designed to
degrade gracefully: if Redis is missing or errors, it behaves as a cache miss so
the API keeps serving from MongoDB.
"""

from __future__ import annotations

import json
from typing import Any

from redis.asyncio import Redis

from src.config.logging import get_logger

logger = get_logger(__name__)


class Cache:
    """Thin JSON cache-aside wrapper around an (optional) Redis client."""

    def __init__(self, redis: Redis | None, ttl: int) -> None:
        self.redis = redis
        self.ttl = ttl

    async def get_json(self, key: str) -> Any | None:
        if self.redis is None:
            return None
        try:
            raw = await self.redis.get(key)
        except Exception as exc:  # cache must never break the request path
            logger.warning("cache_get_error", key=key, error=str(exc))
            return None
        if raw is None:
            logger.info("cache_miss", key=key)
            return None
        logger.info("cache_hit", key=key)
        return json.loads(raw)

    async def set_json(self, key: str, value: Any, ttl: int | None = None) -> None:
        if self.redis is None:
            return
        try:
            await self.redis.set(key, json.dumps(value, default=str), ex=ttl or self.ttl)
        except Exception as exc:
            logger.warning("cache_set_error", key=key, error=str(exc))
