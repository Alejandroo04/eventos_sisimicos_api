"""Entrypoint for the processing worker (PLAN 6.3 / 8 — L3).

Independent consumer of the ``earthquakes:new`` stream (consumer group). For each
event it updates incremental metrics and re-publishes to ``earthquakes:live`` for
the WebSocket. Communicates with ingestion *only* through Redis.

Run with: ``python -m src.workers.processing_main``
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal

import structlog
from prometheus_client import start_http_server
from redis.asyncio import from_url as redis_from_url

from src.config.logging import configure_logging, get_logger
from src.config.settings import get_settings
from src.database.mongodb import mongo_lifespan
from src.events.redis_bus import RedisStreamBus
from src.models.earthquake import Earthquake
from src.repositories.metric_repository import MongoMetricRepository
from src.services.metrics_service import MetricsService
from src.services.processing_service import ProcessingService

CONSUMER_GROUP = "processing"


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    structlog.contextvars.bind_contextvars(service="processing")
    logger = get_logger("workers.processing")

    start_http_server(settings.metrics_port, addr="0.0.0.0")
    logger.info("metrics_server_started", port=settings.metrics_port)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)

    redis = redis_from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamBus(redis)
    consumer_name = os.environ.get("HOSTNAME", "processing-1")

    async with mongo_lifespan(settings) as db:
        metric_repository = MongoMetricRepository(db)
        await metric_repository.ensure_indexes()

        async def publish_live(earthquake: Earthquake) -> None:
            await bus.publish(settings.live_stream, earthquake.model_dump(mode="json"))

        processing = ProcessingService(MetricsService(metric_repository), on_live=publish_live)

        async def handle(event: dict) -> None:
            await processing.process_event(Earthquake(**event))

        try:
            await bus.consume(
                stream=settings.events_stream,
                group=CONSUMER_GROUP,
                consumer=consumer_name,
                handler=handle,
                stop_event=stop_event,
            )
        finally:
            await redis.aclose()

    logger.info("processing_worker_exit")


if __name__ == "__main__":
    asyncio.run(main())
