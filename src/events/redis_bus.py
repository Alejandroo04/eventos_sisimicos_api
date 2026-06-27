"""Redis Streams event bus (PLAN 2 / 6.3 — L3).

Decouples ingestion from processing: ingestion ``publish``es new events, the
processing worker ``consume``s them via a consumer group (at-least-once delivery,
replay and backpressure). On restart the consumer first drains its pending
entries (PEL) so in-flight events are not lost.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable

from redis.asyncio import Redis
from redis.exceptions import ResponseError

from src.config.logging import get_logger

logger = get_logger(__name__)

EventHandler = Callable[[dict], Awaitable[None]]


class RedisStreamBus:
    """Publish/consume helpers over Redis Streams."""

    def __init__(self, redis: Redis) -> None:
        self.redis = redis

    async def publish(self, stream: str, event: dict) -> str:
        """Append an event to a stream as a JSON ``data`` field."""
        return await self.redis.xadd(stream, {"data": json.dumps(event, default=str)})

    async def ensure_group(self, stream: str, group: str) -> None:
        """Create the consumer group (and stream) if it does not exist."""
        try:
            await self.redis.xgroup_create(stream, group, id="0", mkstream=True)
        except ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def consume(
        self,
        *,
        stream: str,
        group: str,
        consumer: str,
        handler: EventHandler,
        count: int = 10,
        block_ms: int = 5000,
        stop_event: asyncio.Event | None = None,
    ) -> None:
        """Consume a stream with a group until ``stop_event`` is set."""
        await self.ensure_group(stream, group)
        # Recover this consumer's pending (unacked) entries after a restart.
        await self._drain_pending(stream, group, consumer, handler, count)

        logger.info("consumer_started", stream=stream, group=group, consumer=consumer)
        while stop_event is None or not stop_event.is_set():
            resp = await self.redis.xreadgroup(
                group, consumer, {stream: ">"}, count=count, block=block_ms
            )
            await self._handle(resp, stream, group, handler)
        logger.info("consumer_stopped", stream=stream, group=group, consumer=consumer)

    async def _drain_pending(
        self,
        stream: str,
        group: str,
        consumer: str,
        handler: EventHandler,
        count: int,
    ) -> None:
        while True:
            resp = await self.redis.xreadgroup(group, consumer, {stream: "0"}, count=count)
            handled = await self._handle(resp, stream, group, handler)
            if handled == 0:
                break

    async def _handle(self, resp, stream: str, group: str, handler: EventHandler) -> int:
        if not resp:
            return 0
        handled = 0
        for _stream, messages in resp:
            for msg_id, fields in messages:
                try:
                    await handler(json.loads(fields["data"]))
                except Exception as exc:  # keep consuming; the entry stays pending
                    logger.error("event_handler_error", msg_id=msg_id, error=str(exc))
                    continue
                await self.redis.xack(stream, group, msg_id)
                handled += 1
        return handled
