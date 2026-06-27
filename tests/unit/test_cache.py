"""Cache-aside helper: hit/miss, no-op without Redis, error tolerance (L1)."""

from __future__ import annotations

from src.api.cache import Cache


class FakeRedis:
    def __init__(self) -> None:
        self.store: dict[str, str] = {}

    async def get(self, key: str):
        return self.store.get(key)

    async def set(self, key: str, value: str, ex=None) -> None:
        self.store[key] = value


class BoomRedis:
    async def get(self, key: str):
        raise RuntimeError("boom")

    async def set(self, key: str, value: str, ex=None) -> None:
        raise RuntimeError("boom")


async def test_set_then_get_roundtrip():
    cache = Cache(FakeRedis(), ttl=10)
    assert await cache.get_json("k") is None  # miss
    await cache.set_json("k", {"a": 1, "b": [1, 2]})
    assert await cache.get_json("k") == {"a": 1, "b": [1, 2]}


async def test_noop_without_redis():
    cache = Cache(None, ttl=10)
    await cache.set_json("k", {"a": 1})
    assert await cache.get_json("k") is None


async def test_redis_errors_degrade_to_miss():
    cache = Cache(BoomRedis(), ttl=10)
    assert await cache.get_json("k") is None
    await cache.set_json("k", {"a": 1})  # must not raise
