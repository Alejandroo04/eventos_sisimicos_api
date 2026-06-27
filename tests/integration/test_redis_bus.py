"""Integration: Redis Streams bus (PLAN 6.3 — L3).

Skipped automatically when Redis is not reachable. Uses an isolated Redis DB.
"""

from __future__ import annotations

import asyncio
import os

import pytest
import pytest_asyncio
import redis.asyncio as aioredis
from src.events.redis_bus import RedisStreamBus

REDIS_URL = os.environ.get("REDIS_BUS_TEST_URL", "redis://localhost:6379/13")


@pytest_asyncio.fixture
async def redis():
    client = aioredis.from_url(REDIS_URL, decode_responses=True)
    try:
        await client.ping()
    except Exception:
        await client.aclose()
        pytest.skip(f"Redis not reachable at {REDIS_URL}")
    await client.flushdb()
    yield client
    await client.flushdb()
    await client.aclose()


async def _consume_until(bus, *, stream, group, consumer, received, expected):
    async def handler(event: dict) -> None:
        received.append(event)

    stop = asyncio.Event()
    task = asyncio.create_task(
        bus.consume(
            stream=stream,
            group=group,
            consumer=consumer,
            handler=handler,
            block_ms=200,
            stop_event=stop,
        )
    )
    for _ in range(50):
        if len(received) >= expected:
            break
        await asyncio.sleep(0.1)
    stop.set()
    await asyncio.wait_for(task, timeout=5)


async def test_publish_consume_ack(redis):
    bus = RedisStreamBus(redis)
    stream, group = "test:new", "g1"

    await bus.publish(stream, {"event_id": "a", "magnitude": 4.2})
    await bus.publish(stream, {"event_id": "b", "magnitude": 5.1})

    received: list[dict] = []
    await _consume_until(
        bus, stream=stream, group=group, consumer="c1", received=received, expected=2
    )

    assert {e["event_id"] for e in received} == {"a", "b"}
    summary = await redis.xpending(stream, group)
    assert summary["pending"] == 0  # everything acknowledged


async def test_pending_recovered_after_restart(redis):
    bus = RedisStreamBus(redis)
    stream, group = "test:new2", "g"
    await bus.ensure_group(stream, group)
    await bus.publish(stream, {"event_id": "x"})

    # Simulate a consumer that received the message but crashed before acking.
    delivered = await redis.xreadgroup(group, "c1", {stream: ">"}, count=10)
    assert delivered  # message now sits in the pending entries list

    # A fresh run with the same consumer name drains the pending entry.
    received: list[dict] = []
    await _consume_until(
        bus, stream=stream, group=group, consumer="c1", received=received, expected=1
    )

    assert received and received[0]["event_id"] == "x"
    summary = await redis.xpending(stream, group)
    assert summary["pending"] == 0
