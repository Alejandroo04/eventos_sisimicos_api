"""Ingestion service (PLAN 6.2).

Polls the USGS feed every ``poll_interval`` seconds and, for each cycle:

1. Fetches features from USGS.
2. Maps each feature to the domain model (coordinate order + epoch ms).
3. Upserts by ``event_id`` (dedup + revisions).
4. Emits newly-inserted events to an injected handler (the seam that becomes a
   direct call to processing in Fase 3 and a Redis Streams publish in Fase 8).
5. Logs totals: received, new, updated, errors.

The handler is an abstraction (DIP): ingestion does not know who consumes the
new events, so processing/transport can change without touching this service.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from uuid import uuid4

import structlog

from src.clients.usgs_client import USGSClient
from src.config.logging import get_logger
from src.models.earthquake import Earthquake
from src.observability.metrics import events_ingested_total
from src.repositories.base import EarthquakeRepository

logger = get_logger(__name__)

NewEventHandler = Callable[[Earthquake], Awaitable[None]]


@dataclass(frozen=True)
class IngestionStats:
    """Outcome of a single ingestion cycle."""

    received: int = 0
    new: int = 0
    updated: int = 0
    errors: int = 0


class IngestionService:
    """Orchestrates fetch -> transform -> upsert -> emit."""

    def __init__(
        self,
        client: USGSClient,
        repository: EarthquakeRepository,
        *,
        poll_interval: int = 180,
        on_new_event: NewEventHandler | None = None,
    ) -> None:
        self.client = client
        self.repository = repository
        self.poll_interval = poll_interval
        self.on_new_event = on_new_event

    async def run_once(self) -> IngestionStats:
        """Run a single ingestion cycle and return its stats."""
        with structlog.contextvars.bound_contextvars(run_id=uuid4().hex[:8]):
            return await self._run_cycle()

    async def _run_cycle(self) -> IngestionStats:
        features = await self.client.fetch_features()
        new = updated = errors = 0

        for feature in features:
            try:
                earthquake = Earthquake.from_feature(feature)
            except (KeyError, TypeError, ValueError) as exc:
                errors += 1
                events_ingested_total.labels(outcome="error").inc()
                logger.warning("ingest_transform_error", error=str(exc))
                continue

            try:
                is_new = await self.repository.upsert(earthquake)
            except Exception as exc:  # isolate per-event failures
                errors += 1
                events_ingested_total.labels(outcome="error").inc()
                logger.warning("ingest_upsert_error", event_id=earthquake.event_id, error=str(exc))
                continue

            if is_new:
                new += 1
                events_ingested_total.labels(outcome="new").inc()
                await self._emit(earthquake)
            else:
                updated += 1
                events_ingested_total.labels(outcome="updated").inc()

        stats = IngestionStats(received=len(features), new=new, updated=updated, errors=errors)
        logger.info(
            "ingest_cycle",
            received=stats.received,
            new=stats.new,
            updated=stats.updated,
            errors=stats.errors,
        )
        return stats

    async def _emit(self, earthquake: Earthquake) -> None:
        if self.on_new_event is None:
            return
        try:
            await self.on_new_event(earthquake)
        except Exception as exc:  # emit must not break ingestion
            logger.warning("ingest_emit_error", event_id=earthquake.event_id, error=str(exc))

    async def run_forever(self, stop_event: asyncio.Event | None = None) -> None:
        """Poll forever until ``stop_event`` is set (graceful shutdown)."""
        logger.info("ingestion_started", poll_interval=self.poll_interval)
        while stop_event is None or not stop_event.is_set():
            try:
                await self.run_once()
            except Exception as exc:  # keep the loop alive across cycle failures
                logger.error("ingest_cycle_failed", error=str(exc))

            if stop_event is None:
                await asyncio.sleep(self.poll_interval)
            else:
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(stop_event.wait(), timeout=self.poll_interval)
        logger.info("ingestion_stopped")
