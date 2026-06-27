"""Entrypoint for the ingestion worker (PLAN 5 / 7).

Wires settings -> Mongo -> repository -> USGS client -> ingestion service and
runs the poll loop until SIGINT/SIGTERM, closing resources cleanly.

Run with: ``python -m src.workers.ingestion_main``
"""

from __future__ import annotations

import asyncio
import contextlib
import signal

from src.clients.usgs_client import USGSClient
from src.config.logging import configure_logging, get_logger
from src.config.settings import get_settings
from src.database.mongodb import mongo_lifespan
from src.repositories.earthquake_repository import MongoEarthquakeRepository
from src.services.ingestion_service import IngestionService


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    logger = get_logger("workers.ingestion")

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        # add_signal_handler is unsupported on some platforms (e.g. Windows).
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)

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
        )
        try:
            await service.run_forever(stop_event)
        finally:
            await client.aclose()

    logger.info("ingestion_worker_exit")


if __name__ == "__main__":
    asyncio.run(main())
