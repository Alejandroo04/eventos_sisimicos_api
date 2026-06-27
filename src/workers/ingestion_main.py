"""Entrypoint for the ingestion worker (PLAN 5 / 7 / 8).

Wires settings -> Mongo -> repository -> USGS client -> ingestion service and
runs the poll loop until SIGINT/SIGTERM, closing resources cleanly. New events
are published to the Redis Stream (L3); an independent processing worker consumes
them.

Run with: ``python -m src.workers.ingestion_main``
"""

from __future__ import annotations

import asyncio
import contextlib
import signal

import structlog
from prometheus_client import start_http_server
from redis.asyncio import from_url as redis_from_url

from src.clients.usgs_client import USGSClient
from src.config.logging import configure_logging, get_logger
from src.config.settings import get_settings
from src.database.mongodb import mongo_lifespan
from src.events.redis_bus import RedisStreamBus
from src.models.earthquake import Earthquake
from src.repositories.earthquake_repository import MongoEarthquakeRepository
from src.services.ingestion_service import IngestionService


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    structlog.contextvars.bind_contextvars(service="ingestion")
    logger = get_logger("workers.ingestion")

    # Expose worker metrics for Prometheus to scrape (L2).
    start_http_server(settings.metrics_port, addr="0.0.0.0")
    logger.info("metrics_server_started", port=settings.metrics_port)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        # add_signal_handler is unsupported on some platforms (e.g. Windows).
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)

    redis = redis_from_url(settings.redis_url, decode_responses=True)
    bus = RedisStreamBus(redis)

    async def publish_new_event(earthquake: Earthquake) -> None:
        await bus.publish(settings.events_stream, earthquake.model_dump(mode="json"))

    async with mongo_lifespan(settings) as db:
        repository = MongoEarthquakeRepository(db)
        await repository.ensure_indexes()

        client = USGSClient(
            settings.usgs_feed_url,
            timeout=settings.usgs_request_timeout_seconds,
            max_retries=settings.usgs_max_retries,
        )
        service = IngestionService(
            client,
            repository,
            poll_interval=settings.poll_interval_seconds,
            on_new_event=publish_new_event,  # L3: publish to the bus
        )
        try:
            await service.run_forever(stop_event)
        finally:
            await client.aclose()
            await redis.aclose()

    logger.info("ingestion_worker_exit")


if __name__ == "__main__":
    asyncio.run(main())
